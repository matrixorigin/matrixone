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

package lockservice

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPhysicalSharedLockRetainsLatestCommitForWaiter(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rangeLock  bool
		waitFirst  bool
		lastCommit timestamp.Timestamp
	}{
		{name: "row-waiter-before-commit", waitFirst: true, lastCommit: timestamp.Timestamp{PhysicalTime: 10}},
		{name: "row-waiter-after-commit", lastCommit: timestamp.Timestamp{}},
		{name: "range-waiter-before-commit", rangeLock: true, waitFirst: true, lastCommit: timestamp.Timestamp{PhysicalTime: 10}},
		{name: "range-waiter-after-commit", rangeLock: true, lastCommit: timestamp.Timestamp{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, services []*service) {
				s := services[0]
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				const tableID = uint64(10)
				row := []byte("m")
				rows, waitKey := [][]byte{row}, row
				shared := newTestRowSharedOptions()
				if tc.rangeLock {
					rows, waitKey = [][]byte{[]byte("a"), []byte("z")}, []byte("z")
					shared = newTestRangeSharedOptions()
				}

				v, err := s.getLockTableWithCreate(ctx, 0, tableID, rows, pb.Sharding_None)
				require.NoError(t, err)
				lt := v.(*localLockTable)
				lt.mu.Lock()
				lt.mu.tableCommittedAt = timestamp.Timestamp{PhysicalTime: 1}
				lt.mu.Unlock()

				txn1, txn2, waiterTxn := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
				defer func() {
					cancel()
					for _, txn := range [][]byte{txn1, txn2, waiterTxn} {
						_ = s.Unlock(context.Background(), txn, timestamp.Timestamp{})
					}
				}()
				_, err = s.Lock(ctx, tableID, rows, txn1, shared)
				require.NoError(t, err)
				_, err = s.Lock(ctx, tableID, rows, txn2, shared)
				require.NoError(t, err)

				type lockResult struct {
					result pb.Result
					err    error
				}
				result := make(chan lockResult, 1)
				startWaiter := func() {
					go func() {
						r, err := s.Lock(ctx, tableID, [][]byte{row}, waiterTxn, newTestRowExclusiveOptions())
						result <- lockResult{r, err}
					}()
					waitWaiters(t, s, tableID, waitKey, 1)
				}
				if tc.waitFirst {
					startWaiter()
				}
				require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{PhysicalTime: 20}))
				if !tc.waitFirst {
					startWaiter()
				}
				require.NoError(t, s.Unlock(ctx, txn2, tc.lastCommit))
				select {
				case got := <-result:
					require.NoError(t, got.err)
					require.True(t, got.result.HasConflict)
					require.True(t, got.result.HasPrevCommit)
					require.Equal(t, timestamp.Timestamp{PhysicalTime: 20}, got.result.Timestamp)
				case <-ctx.Done():
					t.Fatal("waiter did not acquire the released lock")
				}
				require.NoError(t, s.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
			})
		})
	}
}

func TestCloseLocalLockTable(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			rows := newTestRows(1)
			txnID := newTestTxnID(1)
			mustAddTestLock(
				t,
				ctx,
				s,
				table,
				txnID,
				rows,
				pb.Granularity_Row)
			lt.close(closeReasonServiceClose)
			lt.mu.Lock()
			defer lt.mu.Unlock()
			assert.True(t, lt.mu.closed)
			assert.Equal(t, 0, lt.mu.store.Len())
		},
	)
}

func TestCloseLocalLockTableNotifiesOutsideTableMutex(t *testing.T) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			reuse.RunReuseTests(func() {
				logger := getLogger("")
				events := newWaiterEvents(1, nil, nil, time.Hour, nil, logger)
				// A one-element queue makes the old close -> eventC -> worker ->
				// table mutex cycle deterministic with only three waiters.
				events.eventC = make(chan *lockContext, 1)
				events.start()

				lt := newLocalLockTable(
					pb.LockTable{Table: 1, ServiceID: "test"},
					nil,
					events,
					rt.Clock(),
					nil,
					logger,
				).(*localLockTable)

				lock := newRowLock(logger, &lockContext{
					waitTxn: pb.WaitTxn{TxnID: []byte("holder")},
					opts: LockOptions{LockOptions: pb.LockOptions{
						Mode: pb.LockMode_Exclusive,
					}},
				})
				handled := make(chan struct{}, 3)
				waiters := make([]*waiter, 0, 3)
				for i := 0; i < 3; i++ {
					w := acquireWaiter(
						pb.WaitTxn{TxnID: []byte(fmt.Sprintf("waiter-%d", i))},
						"test",
						logger,
					)
					w.setStatus(blocking)
					w.event = event{
						c: &lockContext{
							txn: &activeTxn{RWMutex: &sync.RWMutex{}},
							lockFunc: func(_ *lockContext, _ bool) {
								// The real terminal async path re-enters l.mu while
								// removing the notified waiter.
								lt.mu.Lock()
								lt.mu.Unlock()
								handled <- struct{}{}
							},
						},
						queue: events,
					}
					lock.addWaiter(logger, w)
					waiters = append(waiters, w)
				}
				lt.mu.store.Add([]byte{1}, lock)

				closed := make(chan struct{})
				go func() {
					lt.close(closeReasonServiceClose)
					close(closed)
				}()
				select {
				case <-closed:
				case <-time.After(5 * time.Second):
					t.Fatal("local lock table close deadlocked with a full waiter event queue")
				}
				for _, w := range waiters {
					require.ErrorIs(t, w.mustRecvNotification(logger).err, ErrLockTableNotFound)
					w.close("test", logger)
				}

				events.close()
				require.Len(t, handled, 3)
				lt.mu.RLock()
				require.True(t, lt.mu.closed)
				require.Zero(t, lt.mu.store.Len())
				lt.mu.RUnlock()
			})
		},
	)
}

func TestRemoveLocalLockTableClosesOutsideHolderMutex(t *testing.T) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			reuse.RunReuseTests(func() {
				logger := getLogger("")
				events := newWaiterEvents(1, nil, nil, time.Hour, nil, logger)
				events.eventC = make(chan *lockContext, 1)
				events.start()

				lt := newLocalLockTable(
					pb.LockTable{Table: 1, ServiceID: "test"},
					nil,
					events,
					rt.Clock(),
					nil,
					logger,
				).(*localLockTable)
				holder := &lockTableHolder{
					tables: map[uint64]lockTable{1: lt},
				}
				holders := &lockTableHolders{
					holders: map[uint32]*lockTableHolder{0: holder},
				}

				lock := newRowLock(logger, &lockContext{
					waitTxn: pb.WaitTxn{TxnID: []byte("holder")},
					opts: LockOptions{LockOptions: pb.LockOptions{
						Mode: pb.LockMode_Exclusive,
					}},
				})
				handled := make(chan struct{}, 3)
				waiters := make([]*waiter, 0, 3)
				for i := 0; i < 3; i++ {
					w := acquireWaiter(
						pb.WaitTxn{TxnID: []byte(fmt.Sprintf("waiter-%d", i))},
						"test",
						logger,
					)
					w.setStatus(blocking)
					w.event = event{
						c: &lockContext{
							txn: &activeTxn{RWMutex: &sync.RWMutex{}},
							lockFunc: func(_ *lockContext, _ bool) {
								// A real completion callback validates that its
								// table is still current through this holder.
								_ = holder.get(1)
								handled <- struct{}{}
							},
						},
						queue: events,
					}
					lock.addWaiter(logger, w)
					waiters = append(waiters, w)
				}
				lt.mu.store.Add([]byte{1}, lock)

				removed := make(chan int, 1)
				go func() {
					removed <- holders.removeWithFilter(
						func(_ uint64, _ lockTable) bool { return true },
						closeReasonServiceClose,
					)
				}()
				select {
				case count := <-removed:
					require.Equal(t, 1, count)
				case <-time.After(5 * time.Second):
					t.Fatal("table close retained the holder mutex while the waiter queue was full")
				}
				for _, w := range waiters {
					require.ErrorIs(t, w.mustRecvNotification(logger).err, ErrLockTableNotFound)
					w.close("test", logger)
				}

				events.close()
				require.Len(t, handled, 3)
				require.Nil(t, holder.get(1))
			})
		},
	)
}

func TestCloseLocalLockTableWithBlockedWaiter(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			tableID := uint64(10)

			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()

			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				[]byte{1},
				[][]byte{{1}},
				pb.Granularity_Row)

			var wg sync.WaitGroup
			wg.Add(2)
			// txn2 wait txn1 or txn3
			go func() {
				defer wg.Done()
				_, err := l.Lock(
					ctx,
					tableID,
					[][]byte{{1}},
					[]byte{2},
					newTestRowExclusiveOptions(),
				)
				require.Equal(t, ErrLockTableNotFound, err)
			}()

			// txn3 wait txn2 or txn1
			go func() {
				defer wg.Done()
				_, err := l.Lock(
					ctx,
					tableID,
					[][]byte{{1}},
					[]byte{3},
					newTestRowExclusiveOptions(),
				)
				require.Equal(t, ErrLockTableNotFound, err)
			}()

			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)
			for {
				lt.mu.RLock()
				lock, ok := lt.mu.store.Get([]byte{1})
				require.True(t, ok)
				lt.mu.RUnlock()
				if lock.waiters.size() == 2 {
					break
				}
				time.Sleep(time.Millisecond * 10)
			}

			v.close(closeReasonServiceClose)
			wg.Wait()
		})
}

func TestSynchronousWaiterRemovedFromEventsBeforeAfterWait(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			rows := newTestRows(1, 2)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)

			_, err := s.Lock(ctx, table, rows, txn1, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			waiting := make(chan struct{})
			removed := make(chan bool, 1)
			lt.options.beforeWait = func(c *lockContext) func() {
				if bytes.Equal(c.txn.txnID, txn2) {
					return func() { close(waiting) }
				}
				return func() {}
			}
			lt.options.afterWait = func(c *lockContext) func() {
				if !bytes.Equal(c.txn.txnID, txn2) {
					return func() {}
				}
				return func() {
					lt.events.mu.RLock()
					defer lt.events.mu.RUnlock()
					for _, w := range lt.events.mu.blockedWaiters {
						if w == c.w {
							removed <- false
							return
						}
					}
					removed <- true
				}
			}

			done := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, rows, txn2, newTestRangeExclusiveOptions())
				done <- err
			}()

			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("txn2 did not begin waiting for the range lock")
			}

			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
			require.True(t, <-removed)
			require.NoError(t, <-done)
			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
		},
	)
}

func TestEmptyRangeEndpointIsRemovedBeforeNewRangeLock(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			// Simulate the state left by a failed range waiter cleanup: the two
			// endpoints are both empty, but no longer share their backing state.
			start := Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: newWaiterQueue(),
			}
			end := Lock{
				value:   flagLockRangeEnd | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: newWaiterQueue(),
			}
			lt.mu.Lock()
			lt.mu.store.Add([]byte{1}, start)
			lt.mu.store.Add([]byte{5}, end)
			lt.mu.Unlock()

			txnID := newTestTxnID(2)
			require.NotPanics(t, func() {
				_, err := s.Lock(ctx, table, [][]byte{{0}, {10}}, txnID, newTestRangeExclusiveOptions())
				require.NoError(t, err)
			})
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))

			lt.mu.RLock()
			require.Zero(t, lt.mu.store.Len())
			lt.mu.RUnlock()
		},
	)
}

func TestEmptyRangeEndpointDoesNotSpliceAdjacentLiveRange(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(_ context.Context, _ *service, lt *localLockTable) {
			// The empty start at 1 is an orphan. The live range [3, 5] is
			// adjacent in the ordered store, but its end at 5 is not the
			// orphan's counterpart.
			sharedHolders := newHolders()
			sharedHolders.add(pb.WaitTxn{TxnID: []byte("holder")})
			sharedWaiters := newWaiterQueue()
			sharedWaiters.init(lt.logger)
			staleWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			staleWaiters.init(lt.logger)

			stale := Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: staleWaiters,
			}
			liveStart := Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: sharedHolders,
				waiters: sharedWaiters,
			}
			liveEnd := Lock{
				value:   flagLockRangeEnd | flagLockExclusiveMode,
				holders: sharedHolders,
				waiters: sharedWaiters,
			}

			lt.mu.Lock()
			lt.mu.store.Add([]byte{1}, stale)
			lt.mu.store.Add([]byte{3}, liveStart)
			lt.mu.store.Add([]byte{5}, liveEnd)
			lt.deleteEmptyLockLocked([]byte{1}, stale)
			_, startOK := lt.mu.store.Get([]byte{1})
			liveStart, liveStartOK := lt.mu.store.Get([]byte{3})
			liveEnd, liveEndOK := lt.mu.store.Get([]byte{5})
			lt.mu.Unlock()

			require.False(t, startOK, "orphan endpoint should be removed")
			require.True(t, staleWaiters.returned, "orphan endpoint state should be returned when unreferenced")
			require.True(t, liveStartOK)
			require.True(t, liveEndOK)
			require.Same(t, sharedHolders, liveStart.holders)
			require.Same(t, sharedWaiters, liveStart.waiters)
			require.True(t, liveStart.isLockRangeStart())
			require.Same(t, sharedHolders, liveEnd.holders)
			require.Same(t, sharedWaiters, liveEnd.waiters)
			require.True(t, liveEnd.isLockRangeEnd())
		},
	)
}

func TestEmptyRangeEndpointDoesNotSpliceEnclosingLiveRange(t *testing.T) {
	table := uint64(13)
	getRunner(false)(
		t,
		table,
		func(_ context.Context, _ *service, lt *localLockTable) {
			sharedHolders := newHolders()
			sharedHolders.add(pb.WaitTxn{TxnID: []byte("holder")})
			sharedWaiters := newWaiterQueue()
			sharedWaiters.init(lt.logger)
			staleWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			staleWaiters.init(lt.logger)

			liveStart := Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: sharedHolders,
				waiters: sharedWaiters,
			}
			stale := Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: staleWaiters,
			}
			liveEnd := Lock{
				value:   flagLockRangeEnd | flagLockExclusiveMode,
				holders: sharedHolders,
				waiters: sharedWaiters,
			}

			lt.mu.Lock()
			lt.mu.store.Add([]byte{0}, liveStart)
			lt.mu.store.Add([]byte{1}, stale)
			lt.mu.store.Add([]byte{3}, liveEnd)
			lt.deleteEmptyLockLocked([]byte{1}, stale)
			_, staleOK := lt.mu.store.Get([]byte{1})
			liveStart, liveStartOK := lt.mu.store.Get([]byte{0})
			liveEnd, liveEndOK := lt.mu.store.Get([]byte{3})
			lt.mu.Unlock()

			require.False(t, staleOK, "enclosed orphan endpoint should be removed")
			require.True(t, staleWaiters.returned, "enclosed orphan state should be returned when unreferenced")
			require.True(t, liveStartOK)
			require.True(t, liveEndOK)
			require.Same(t, sharedHolders, liveStart.holders)
			require.Same(t, sharedWaiters, liveStart.waiters)
			require.Same(t, sharedHolders, liveEnd.holders)
			require.Same(t, sharedWaiters, liveEnd.waiters)
		},
	)
}

func TestEmptyRangeEndDoesNotSpliceEnclosingLiveRange(t *testing.T) {
	table := uint64(14)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			txnID := newTestTxnID(1)
			_, err := s.Lock(ctx, table, newTestRows(1, 10), txnID, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			staleWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			staleWaiters.init(lt.logger)
			staleEnd := Lock{
				value:   flagLockRangeEnd | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: staleWaiters,
			}

			lt.mu.Lock()
			lt.mu.store.Add([]byte{5}, staleEnd)
			lt.deleteEmptyLockLocked([]byte{5}, staleEnd)
			_, orphanOK := lt.mu.store.Get([]byte{5})
			_, startOK := lt.mu.store.Get([]byte{1})
			_, endOK := lt.mu.store.Get([]byte{10})
			lt.mu.Unlock()

			require.False(t, orphanOK, "enclosed orphan range-end should be removed")
			require.True(t, staleWaiters.returned, "orphan state should be returned when unreferenced")
			require.True(t, startOK)
			require.True(t, endOK)

			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
			lt.mu.RLock()
			require.Zero(t, lt.mu.store.Len(), "unlock should not leave an entry backed by returned pools")
			lt.mu.RUnlock()
		},
	)
}

func TestMultipleEmptyRangeEndsDoNotRetainLiveStateAfterUnlock(t *testing.T) {
	table := uint64(15)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			txnID := newTestTxnID(1)
			_, err := s.Lock(ctx, table, newTestRows(1, 10), txnID, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			w := acquireWaiter(
				pb.WaitTxn{TxnID: []byte("multiple-orphan-endpoints")},
				"multiple orphan endpoint test",
				lt.logger,
			)
			defer w.close("multiple orphan endpoint test", lt.logger)

			orphanWaiters := make([]*staleSnapshotReadTrapQueue, 2)
			for i := range orphanWaiters {
				orphanWaiters[i] = &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
				orphanWaiters[i].init(lt.logger)
				orphanWaiters[i].put(w)
			}

			lt.mu.Lock()
			for i, key := range [][]byte{{5}, {7}} {
				lt.mu.store.Add(key, Lock{
					value:   flagLockRangeEnd | flagLockExclusiveMode,
					holders: newHolders(),
					waiters: orphanWaiters[i],
				})
			}
			// A missing last-wait key forces the batch cleanup path, which
			// snapshots both orphan endpoints before deleting either one.
			c := &lockContext{
				txn:              &activeTxn{txnKey: "multiple-orphan-endpoints"},
				rangeLastWaitKey: []byte{9},
			}
			lt.closeRangeWaiterLocked(c, w, false)
			lt.mu.Unlock()

			for _, waiters := range orphanWaiters {
				require.True(t, waiters.returned, "orphan state should be returned when unreferenced")
			}
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))

			lt.mu.RLock()
			remaining := lt.mu.store.Len()
			lt.mu.RUnlock()
			require.Zero(t, remaining, "unlock must not leave a key backed by returned live state")
		},
	)
}

func TestMixedEmptyRangeEndpointsDoNotRetainLiveStateAfterUnlock(t *testing.T) {
	table := uint64(16)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			txnID := newTestTxnID(1)
			_, err := s.Lock(ctx, table, newTestRows(1, 10), txnID, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			w := acquireWaiter(
				pb.WaitTxn{TxnID: []byte("mixed-orphan-endpoints")},
				"mixed orphan endpoint test",
				lt.logger,
			)
			defer w.close("mixed orphan endpoint test", lt.logger)

			orphanEndWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			orphanEndWaiters.init(lt.logger)
			orphanEndWaiters.put(w)
			orphanStartWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			orphanStartWaiters.init(lt.logger)
			orphanStartWaiters.put(w)

			lt.mu.Lock()
			lt.mu.store.Add([]byte{5}, Lock{
				value:   flagLockRangeEnd | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: orphanEndWaiters,
			})
			lt.mu.store.Add([]byte{7}, Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: orphanStartWaiters,
			})
			// A missing last-wait key forces the batch cleanup path, which snapshots
			// both mixed orphan endpoints before deleting either one.
			c := &lockContext{
				txn:              &activeTxn{txnKey: "mixed-orphan-endpoints"},
				rangeLastWaitKey: []byte{9},
			}
			lt.closeRangeWaiterLocked(c, w, false)
			lt.mu.Unlock()

			require.True(t, orphanEndWaiters.returned)
			require.True(t, orphanStartWaiters.returned)
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))

			lt.mu.RLock()
			remaining := lt.mu.store.Len()
			lt.mu.RUnlock()
			require.Zero(t, remaining, "unlock must remove every endpoint backed by the returned live state")
		},
	)
}

func TestEmptyRangeEndpointLockCleanupOrdersDoNotRetainLiveState(t *testing.T) {
	table := uint64(17)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			cases := []struct {
				name      string
				firstKey  []byte
				secondKey []byte
			}{
				{
					name:      "start-first",
					firstKey:  []byte{7},
					secondKey: []byte{5},
				},
				{
					name:      "end-first",
					firstKey:  []byte{5},
					secondKey: []byte{7},
				},
			}

			for i, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					caseTable := table + uint64(i)
					ownerTxnID := newTestTxnID(byte(1 + i))
					_, err := s.Lock(
						ctx,
						caseTable,
						newTestRows(1, 10),
						ownerTxnID,
						newTestRangeExclusiveOptions(),
					)
					require.NoError(t, err)
					v, err := s.getLockTable(context.Background(), 0, caseTable)
					require.NoError(t, err)
					lt := v.(*localLockTable)

					orphanEndWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
					orphanEndWaiters.init(lt.logger)
					orphanStartWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
					orphanStartWaiters.init(lt.logger)

					lt.mu.Lock()
					lt.mu.store.Add([]byte{5}, Lock{
						value:   flagLockRangeEnd | flagLockExclusiveMode,
						holders: newHolders(),
						waiters: orphanEndWaiters,
					})
					lt.mu.store.Add([]byte{7}, Lock{
						value:   flagLockRangeStart | flagLockExclusiveMode,
						holders: newHolders(),
						waiters: orphanStartWaiters,
					})
					lt.mu.Unlock()

					cleanup := func(key []byte, txnNumber byte, state *staleSnapshotReadTrapQueue) {
						options := newTestRowExclusiveOptions()
						options.Policy = pb.WaitPolicy_FastFail
						txnID := newTestTxnID(txnNumber)
						_, err := s.Lock(ctx, caseTable, [][]byte{key}, txnID, options)
						if err != nil {
							require.ErrorIs(t, err, ErrLockConflict)
						}
						require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
						require.True(t, state.returned, "cleanup must return the orphan state")
						lt.mu.RLock()
						_, ok := lt.mu.store.Get(key)
						lt.mu.RUnlock()
						require.False(t, ok, "cleanup must remove the orphan endpoint")
					}

					firstState := orphanStartWaiters
					secondState := orphanEndWaiters
					if bytes.Equal(tc.firstKey, []byte{5}) {
						firstState = orphanEndWaiters
						secondState = orphanStartWaiters
					}
					cleanup(tc.firstKey, byte(10+i*2), firstState)
					cleanup(tc.secondKey, byte(11+i*2), secondState)

					require.NoError(t, s.Unlock(ctx, ownerTxnID, timestamp.Timestamp{}))
					lt.mu.RLock()
					remaining := lt.mu.store.Len()
					lt.mu.RUnlock()
					require.Zero(t, remaining, "owner unlock must not leave returned live state")
				})
			}
		},
	)
}

func TestMismatchedRangeEndpointRepairsLiveCounterpart(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			txnID := newTestTxnID(1)
			_, err := s.Lock(ctx, table, newTestRows(1, 5), txnID, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			// Keep the live range-end, but replace only the start's backing state
			// with an empty state. This is the half-live shape left by a failed
			// waiter cleanup and must be repaired before the next merge scan.
			lt.mu.Lock()
			staleStart, ok := lt.mu.store.Get([]byte{1})
			require.True(t, ok)
			staleStart.holders = newHolders()
			staleStart.waiters = newWaiterQueue()
			lt.mu.store.Add([]byte{1}, staleStart)
			lt.mu.Unlock()

			require.NotPanics(t, func() {
				_, err = s.Lock(ctx, table, newTestRows(0, 10), txnID, newTestRangeExclusiveOptions())
			})
			require.NoError(t, err)

			lt.mu.RLock()
			startLock, startOK := lt.mu.store.Get([]byte{0})
			endLock, endOK := lt.mu.store.Get([]byte{10})
			_, oldStartOK := lt.mu.store.Get([]byte{1})
			_, oldEndOK := lt.mu.store.Get([]byte{5})
			lt.mu.RUnlock()
			require.True(t, startOK)
			require.True(t, endOK)
			require.False(t, oldStartOK)
			require.False(t, oldEndOK)
			require.True(t, startLock.isLockRangeStart())
			require.True(t, endLock.isLockRangeEnd())
			require.Same(t, startLock.holders, endLock.holders)
			require.Same(t, startLock.waiters, endLock.waiters)

			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
			lt.mu.RLock()
			require.Zero(t, lt.mu.store.Len())
			lt.mu.RUnlock()
		},
	)
}

func TestMismatchedRangeEndRepairsLiveCounterpart(t *testing.T) {
	table := uint64(11)
	getRunner(false)(
		t,
		table,
		func(_ context.Context, _ *service, lt *localLockTable) {
			sharedHolders := newHolders()
			sharedHolders.add(pb.WaitTxn{TxnID: []byte("holder")})
			sharedWaiters := newWaiterQueue()
			sharedWaiters.init(lt.logger)
			staleEnd := Lock{
				value:   flagLockRangeEnd | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: newWaiterQueue(),
			}
			liveStart := Lock{
				value:   flagLockRangeStart | flagLockExclusiveMode,
				holders: sharedHolders,
				waiters: sharedWaiters,
			}
			lt.mu.Lock()
			lt.mu.store.Add([]byte{1}, liveStart)
			lt.mu.store.Add([]byte{5}, staleEnd)
			lt.deleteEmptyLockLocked([]byte{5}, staleEnd)
			startLock, startOK := lt.mu.store.Get([]byte{1})
			endLock, endOK := lt.mu.store.Get([]byte{5})
			lt.mu.Unlock()

			require.True(t, startOK)
			require.True(t, endOK)
			require.Same(t, sharedHolders, startLock.holders)
			require.Same(t, sharedWaiters, startLock.waiters)
			require.Same(t, sharedHolders, endLock.holders)
			require.Same(t, sharedWaiters, endLock.waiters)
			require.True(t, endLock.isLockRangeEnd())
		},
	)
}

// staleSnapshotReadTrapQueue represents a waiter queue after its backing
// object has been returned to the pool. A stale batch snapshot must never
// call size on it. init/put clear the trap so a later legitimate pool reuse
// does not poison unrelated tests.
type staleSnapshotReadTrapQueue struct {
	waiterQueue
	returned bool
}

func (q *staleSnapshotReadTrapQueue) init(logger *log.MOLogger) {
	q.waiterQueue.init(logger)
	q.returned = false
}

func (q *staleSnapshotReadTrapQueue) put(ws ...*waiter) {
	q.returned = false
	q.waiterQueue.put(ws...)
}

func (q *staleSnapshotReadTrapQueue) reset() {
	q.waiterQueue.reset()
	q.returned = true
}

func (q *staleSnapshotReadTrapQueue) size() int {
	if q.returned {
		panic("stale batch snapshot read after lock state was returned to pool")
	}
	return q.waiterQueue.size()
}

func TestDeleteEmptyLockSkipsStaleBatchSnapshotAfterPairCleanup(t *testing.T) {
	table := uint64(12)
	getRunner(false)(
		t,
		table,
		func(_ context.Context, _ *service, lt *localLockTable) {
			w := acquireWaiter(
				pb.WaitTxn{TxnID: []byte("stale-batch-waiter")},
				"stale batch snapshot test",
				lt.logger,
			)
			defer w.close("stale batch snapshot test", lt.logger)

			// closeRangeWaiterLocked collects both values before it starts
			// deleting them. Use distinct backing states and queues to force the
			// mismatched-pair cleanup path that returns both states to the pools.
			startWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			startWaiters.init(lt.logger)
			startWaiters.put(w)
			endWaiters := &staleSnapshotReadTrapQueue{waiterQueue: newWaiterQueue()}
			endWaiters.init(lt.logger)
			endWaiters.put(w)
			start := Lock{
				createAt: time.Now(),
				value:    flagLockRangeStart | flagLockExclusiveMode,
				holders:  newHolders(),
				waiters:  startWaiters,
			}
			end := Lock{
				createAt: time.Now(),
				value:    flagLockRangeEnd | flagLockExclusiveMode,
				holders:  newHolders(),
				waiters:  endWaiters,
			}

			lt.mu.Lock()
			defer lt.mu.Unlock()
			lt.mu.store.Add([]byte{1}, start)
			lt.mu.store.Add([]byte{5}, end)
			second, secondOK := lt.mu.store.Get([]byte{5})
			require.True(t, secondOK)

			// The missing last-wait key forces the real batch path. The first
			// endpoint removes both store entries and releases both queues. The
			// second snapshot therefore points at an already returned queue; its
			// size method traps the old implementation before it can inspect the
			// pooled state.
			c := &lockContext{
				txn:              &activeTxn{txnKey: "stale-batch-test"},
				rangeLastWaitKey: []byte{9},
			}
			require.NotPanics(t, func() {
				lt.closeRangeWaiterLocked(c, w, false)
			})
			require.Zero(t, lt.mu.store.Len())
			require.True(t, startWaiters.returned)
			require.True(t, endWaiters.returned)

			// Also cover replacement rather than deletion: an old snapshot must
			// not remove a new lock installed at the same key.
			replacement := Lock{
				createAt: time.Now(),
				value:    flagLockRangeEnd | flagLockExclusiveMode,
				holders:  newHolders(),
				waiters:  newWaiterQueue(),
			}
			lt.mu.store.Add([]byte{5}, replacement)
			require.NotPanics(t, func() {
				lt.deleteEmptyLockLocked([]byte{5}, second)
			})
			current, currentOK := lt.mu.store.Get([]byte{5})

			require.True(t, currentOK)
			require.Same(t, replacement.holders, current.holders)
			require.Same(t, replacement.waiters, current.waiters)
			_, deleted := lt.mu.store.Delete([]byte{5})
			require.True(t, deleted)
			replacement.release()
		},
	)
}

func TestEmptyRowLockIsRemovedBeforeNewRowLock(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			stale := Lock{
				value:   flagLockRow | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: newWaiterQueue(),
			}
			lt.mu.Lock()
			lt.mu.store.Add([]byte{3}, stale)
			lt.mu.Unlock()

			txnID := newTestTxnID(2)
			require.NotPanics(t, func() {
				_, err := s.Lock(ctx, table, [][]byte{{3}}, txnID, newTestRowExclusiveOptions())
				require.NoError(t, err)
			})
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))

			lt.mu.RLock()
			require.Zero(t, lt.mu.store.Len())
			lt.mu.RUnlock()
		},
	)
}

func TestMergeRangeRestartsAfterEmptyConflict(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			rangeRows := newTestRows(1, 2)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			_, err := s.Lock(ctx, table, rangeRows, txn1, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			waiting := make(chan struct{})
			var waitingOnce sync.Once
			lt.options.beforeWait = func(c *lockContext) func() {
				if !bytes.Equal(c.txn.txnID, txn2) {
					return func() {}
				}
				return func() { waitingOnce.Do(func() { close(waiting) }) }
			}

			txn2Done := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, rangeRows, txn2, newTestRangeExclusiveOptions())
				txn2Done <- err
			}()
			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("txn2 did not begin waiting for the range lock")
			}

			// Make the first range scan encounter an empty row only after it has
			// already merged txn1's [1, 2] lock and txn2's waiter.
			stale := Lock{
				value:   flagLockRow | flagLockExclusiveMode,
				holders: newHolders(),
				waiters: newWaiterQueue(),
			}
			lt.mu.Lock()
			lt.mu.store.Add([]byte{5}, stale)
			lt.mu.Unlock()

			_, err = s.Lock(ctx, table, newTestRows(1, 10), txn1, newTestRangeExclusiveOptions())
			require.NoError(t, err)

			lt.mu.RLock()
			startLock, startOK := lt.mu.store.Get([]byte{1})
			endLock, endOK := lt.mu.store.Get([]byte{10})
			lt.mu.RUnlock()
			require.True(t, startOK)
			require.True(t, endOK)
			require.Equal(t, 1, startLock.waiters.size(), "retry must not duplicate the waiter")
			require.Equal(t, 1, endLock.waiters.size(), "retry must not duplicate the waiter")

			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
			select {
			case err := <-txn2Done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("txn2 did not acquire the range lock after txn1 released it")
			}
			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
		},
	)
}

func TestMergeContextClearsMergedWaiterReferences(t *testing.T) {
	to := newWaiterQueue()
	to.init(getLogger(""))
	c := newMergeContext(to)
	q1 := newWaiterQueue()
	q2 := newWaiterQueue()
	c.mergedWaiters = append(c.mergedWaiters, q1, q2)

	c.restart()
	require.Empty(t, c.mergedWaiters)
	for _, q := range c.mergedWaiters[:cap(c.mergedWaiters)] {
		require.Nil(t, q, "restart must clear backing waiter-queue references")
	}

	c.mergedWaiters = append(c.mergedWaiters, q1, q2)
	c.close()
	for _, q := range c.mergedWaiters[:cap(c.mergedWaiters)] {
		require.Nil(t, q, "close must clear backing waiter-queue references")
	}
	to.rollbackChange()
}

func TestMergeRangeWithNoConflict(t *testing.T) {
	cases := []struct {
		txnID         string
		existsLock    [][][]byte
		waitOnLock    [][]byte
		existsWaiters [][]string
		newLock       [][]byte
		mergedLocks   [][]byte
		mergedWaiters [][]string
		flags         []byte
	}{
		{
			txnID:         "[] + [1, 2] = [1, 2]",
			existsLock:    [][][]byte{},
			newLock:       [][]byte{{1}, {2}},
			mergedLocks:   [][]byte{{1}, {2}},
			mergedWaiters: [][]string{nil},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:         "[1] + [2,3] = [1, 2, 3]",
			existsLock:    [][][]byte{{{1}}},
			newLock:       [][]byte{{2}, {3}},
			mergedLocks:   [][]byte{{1}, {2}, {3}},
			waitOnLock:    [][]byte{{1}},
			existsWaiters: [][]string{{"1"}},
			mergedWaiters: [][]string{{"1"}, nil},
			flags:         []byte{flagLockRow, flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:         "[1] + [1,3] = [1, 3]",
			existsLock:    [][][]byte{{{1}}},
			newLock:       [][]byte{{1}, {3}},
			mergedLocks:   [][]byte{{1}, {3}},
			waitOnLock:    [][]byte{{1}},
			existsWaiters: [][]string{{"1"}},
			mergedWaiters: [][]string{{"1"}},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:         "[1] + [2] + [1, 3] = [1, 3]",
			existsLock:    [][][]byte{{{1}}, {{2}}},
			newLock:       [][]byte{{1}, {3}},
			mergedLocks:   [][]byte{{1}, {3}},
			waitOnLock:    [][]byte{{1}, {2}},
			existsWaiters: [][]string{{"1"}, {"2"}},
			mergedWaiters: [][]string{{"1", "2"}},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:         "[1] + [2] + [3] + [1, 3] = [1, 3]",
			existsLock:    [][][]byte{{{1}}, {{2}}, {{3}}},
			newLock:       [][]byte{{1}, {3}},
			mergedLocks:   [][]byte{{1}, {3}},
			waitOnLock:    [][]byte{{1}, {2}, {3}},
			existsWaiters: [][]string{{"1"}, {"2"}, {"3"}},
			mergedWaiters: [][]string{{"1", "2", "3"}},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:         "[1] + [2] + [3] + [4] + [1, 3] = [1, 3] + [4]",
			existsLock:    [][][]byte{{{1}}, {{2}}, {{3}}, {{4}}},
			newLock:       [][]byte{{1}, {3}},
			mergedLocks:   [][]byte{{1}, {3}, {4}},
			waitOnLock:    [][]byte{{1}, {2}, {3}, {4}},
			existsWaiters: [][]string{{"1"}, {"2"}, {"3"}, {"4"}},
			mergedWaiters: [][]string{{"1", "2", "3"}, {"4"}},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd, flagLockRow},
		},

		{
			txnID:         "[1, 2] + [3, 4] = [1, 2] + [3, 4]",
			existsLock:    [][][]byte{{{1}, {2}}},
			newLock:       [][]byte{{3}, {4}},
			mergedLocks:   [][]byte{{1}, {2}, {3}, {4}},
			waitOnLock:    [][]byte{{2}},
			existsWaiters: [][]string{{"1"}},
			mergedWaiters: [][]string{{"1"}, nil},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd, flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[3, 4] + [1, 2] = [1, 2] + [3, 4]",
			existsLock:  [][][]byte{{{3}, {4}}},
			newLock:     [][]byte{{1}, {2}},
			mergedLocks: [][]byte{{1}, {2}, {3}, {4}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd, flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 4] + [1, 3] = [1, 4]",
			existsLock:  [][][]byte{{{1}, {4}}},
			newLock:     [][]byte{{1}, {3}},
			mergedLocks: [][]byte{{1}, {4}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 4] + [1, 4] = [1, 4]",
			existsLock:  [][][]byte{{{1}, {4}}},
			newLock:     [][]byte{{1}, {4}},
			mergedLocks: [][]byte{{1}, {4}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 4] + [1, 5] = [1, 5]",
			existsLock:  [][][]byte{{{1}, {4}}},
			newLock:     [][]byte{{1}, {5}},
			mergedLocks: [][]byte{{1}, {5}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[2, 4] + [1, 5] = [1, 5]",
			existsLock:  [][][]byte{{{2}, {4}}},
			newLock:     [][]byte{{1}, {5}},
			mergedLocks: [][]byte{{1}, {5}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 4] + [2, 5] = [1, 5]",
			existsLock:  [][][]byte{{{1}, {4}}},
			newLock:     [][]byte{{2}, {5}},
			mergedLocks: [][]byte{{1}, {5}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[2, 5] + [1, 4] = [1, 5]",
			existsLock:  [][][]byte{{{2}, {5}}},
			newLock:     [][]byte{{1}, {4}},
			mergedLocks: [][]byte{{1}, {5}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 5] + [2, 5] = [1, 5]",
			existsLock:  [][][]byte{{{1}, {5}}},
			newLock:     [][]byte{{2}, {5}},
			mergedLocks: [][]byte{{1}, {5}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[2, 5] + [1, 5] = [1, 5]",
			existsLock:  [][][]byte{{{2}, {5}}},
			newLock:     [][]byte{{1}, {5}},
			mergedLocks: [][]byte{{1}, {5}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[2, 6] + [1, 5] = [1, 6]",
			existsLock:  [][][]byte{{{2}, {6}}},
			newLock:     [][]byte{{1}, {5}},
			mergedLocks: [][]byte{{1}, {6}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 5] + [2, 6] = [1, 6]",
			existsLock:  [][][]byte{{{1}, {5}}},
			newLock:     [][]byte{{2}, {6}},
			mergedLocks: [][]byte{{1}, {6}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[5, 6] + [1, 5] = [1, 6]",
			existsLock:  [][][]byte{{{5}, {6}}},
			newLock:     [][]byte{{1}, {5}},
			mergedLocks: [][]byte{{1}, {6}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[1, 5] + [5, 6] = [1, 6]",
			existsLock:  [][][]byte{{{1}, {5}}},
			newLock:     [][]byte{{5}, {6}},
			mergedLocks: [][]byte{{1}, {6}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:       "[2, 3] + [1, 4] = [1, 4]",
			existsLock:  [][][]byte{{{2}, {3}}, {{1}, {4}}},
			newLock:     [][]byte{{1}, {4}},
			mergedLocks: [][]byte{{1}, {4}},
			flags:       []byte{flagLockRangeStart, flagLockRangeEnd},
		},

		{
			txnID:         "[1, 2] + [3, 4] + [5] + [6] + [1, 5] = [1, 5] + [6]",
			existsLock:    [][][]byte{{{1}, {2}}, {{3}, {4}}, {{5}}, {{6}}},
			newLock:       [][]byte{{1}, {5}},
			mergedLocks:   [][]byte{{1}, {5}, {6}},
			waitOnLock:    [][]byte{{2}, {4}, {5}},
			existsWaiters: [][]string{{"1", "2"}, {"3", "4"}, {"5"}},
			mergedWaiters: [][]string{{"1", "2", "3", "4", "5"}, nil},
			flags:         []byte{flagLockRangeStart, flagLockRangeEnd, flagLockRow},
		},
	}

	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()

			table := uint64(10)
			for _, c := range cases {
				stopper := stopper.NewStopper("")
				v, err := l.getLockTableWithCreate(context.Background(), 0, table, nil, pb.Sharding_None)
				require.NoError(t, err)
				lt := v.(*localLockTable)

				for _, rows := range c.existsLock {
					opts := pb.LockOptions{}
					if len(rows) > 1 {
						opts.Granularity = pb.Granularity_Range
					}
					_, err := l.Lock(ctx, table, rows, []byte(c.txnID), opts)
					require.NoError(t, err)
				}
				for i, lock := range c.waitOnLock {
					lt.mu.Lock()
					lock, ok := lt.mu.store.Get(lock)
					if !ok {
						panic(ok)
					}
					var wg sync.WaitGroup
					for _, txnID := range c.existsWaiters[i] {
						w := acquireWaiter(pb.WaitTxn{TxnID: []byte(txnID)}, "", nil)
						w.setStatus(blocking)
						lock.waiters.put(w)
						wg.Add(1)
						require.NoError(t, stopper.RunTask(func(ctx context.Context) {
							wg.Done()
							w.wait(ctx, getLogger(""))
							w.close("", nil)
						}))
					}
					wg.Wait()
					lt.mu.Unlock()
				}

				opts := pb.LockOptions{}
				opts.Granularity = pb.Granularity_Range
				_, err = l.Lock(ctx, table, c.newLock, []byte(c.txnID), opts)
				require.NoError(t, err)

				lt.mu.Lock()
				var keys [][]byte
				var flags []byte
				idx := 0
				lt.mu.store.Iter(func(b []byte, l Lock) bool {
					keys = append(keys, b)
					flags = append(flags, l.value)
					if !l.isLockRangeStart() {
						if len(c.mergedWaiters) == 0 {
							assert.Equal(t, 0, l.waiters.size())
						} else {
							var waitTxns []string
							l.waiters.iter(func(v *waiter) bool {
								waitTxns = append(waitTxns, string(v.txn.TxnID))
								return true
							})
							require.Equal(t, c.mergedWaiters[idx], waitTxns)
							idx++
						}
					}
					return true
				})
				lt.mu.Unlock()
				require.Equal(t, c.mergedLocks, keys)
				for idx, v := range flags {
					assert.NotEqual(t, 0, v&c.flags[idx])
				}

				txn := l.activeTxnHolder.getActiveTxn([]byte(c.txnID), false, "")
				require.NotNil(t, txn)
				fn := func(values [][]byte) [][]byte {
					sort.Slice(values, func(i, j int) bool {
						return bytes.Compare(values[i], values[j]) < 0
					})
					return values
				}
				assert.Equal(t, fn(c.mergedLocks), fn(txn.getHoldLocksLocked(0).tableKeys[table].slice().all()))

				assert.NoError(t, l.Unlock(ctx, []byte(c.txnID), timestamp.Timestamp{}))
				stopper.Stop()
				table++
			}
		})
}

func TestLocalLockTableMultipleRowLocksCannotMissIfFoundSelfTxn(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			tableID := uint64(10)
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()

			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				[]byte{2},
				[][]byte{{1}},
				pb.Granularity_Row)

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				mustAddTestLock(
					t,
					ctx,
					l,
					tableID,
					[]byte{1},
					[][]byte{{1}},
					pb.Granularity_Row)
			}()
			go func() {
				defer wg.Done()
				waitWaiters(t, l, tableID, []byte{1}, 1)
				mustAddTestLock(
					t,
					ctx,
					l,
					tableID,
					[]byte{1},
					[][]byte{{1}, {2}},
					pb.Granularity_Row)
			}()

			waitWaiters(t, l, tableID, []byte{1}, 2)
			require.NoError(t, l.Unlock(ctx, []byte{2}, timestamp.Timestamp{}))

			wg.Wait()
			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)
			lt.mu.Lock()
			defer lt.mu.Unlock()
			require.Equal(t, 2, lt.mu.store.Len())
		})
}

func TestIssue9856(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			tableID := uint64(10)

			l := s[0]
			ctx := context.Background()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			values := `{"start": "073a150a3a153100", "end": "083a15083a1608c000", "mode": "Exclusive"}
			{"start": "013a15093a150100", "end": "033a15093a160bb800", "mode": "Exclusive"}
			{"start": "013a15013a150100", "end": "033a15013a160bb800", "mode": "Exclusive"}
			{"start": "093a15053a150100", "end": "0a3a15053a160bb800", "mode": "Exclusive"}
			{"start": "053a15043a160ba300", "end": "083a15013a160bb800", "mode": "Exclusive"}
			{"start": "093a15023a150100", "end": "0a3a15023a160baf00", "mode": "Exclusive"}
			{"start": "013a15073a150c00", "end": "043a15063a160bb800", "mode": "Exclusive"}
			{"start": "093a15083a150100", "end": "0a3a15083a160bb800", "mode": "Exclusive"}
			{"start": "053a15023a1608b300", "end": "073a15023a160bb800", "mode": "Exclusive"}
			{"start": "013a15033a150100", "end": "043a15013a160bb800", "mode": "Exclusive"}
			{"start": "053a15093a150100", "end": "083a15053a160bb800", "mode": "Exclusive"}
			{"start": "013a15063a150100", "end": "043a15043a160bb800", "mode": "Exclusive"}
			{"start": "053a15083a150100", "end": "083a15043a160bb800", "mode": "Exclusive"}
			{"start": "013a15043a1605d500", "end": "043a15033a160bb800", "mode": "Exclusive"}
			{"start": "053a15063a150100", "end": "073a15053a160bb800", "mode": "Exclusive"}
			{"start": "013a150a3a1605db00", "end": "053a15013a1602b200", "mode": "Exclusive"}
			{"start": "083a15083a1608c100", "end": "093a15013a16059800", "mode": "Exclusive"}
			{"start": "013a15093a160b8600", "end": "043a15083a160bb800", "mode": "Exclusive"}
			{"start": "093a15013a16059900", "end": "0a3a15013a16031f00", "mode": "Exclusive"}
			{"start": "093a15063a1602e000", "end": "0a3a15063a160bb800", "mode": "Exclusive"}
			{"start": "053a15053a150100", "end": "083a15023a16055200", "mode": "Exclusive"}
			{"start": "013a15083a150100", "end": "043a15073a16057300", "mode": "Exclusive"}
			{"start": "013a15063a1605a300", "end": "043a15053a160bb800", "mode": "Exclusive"}
			{"start": "093a15073a160b7000", "end": "0a3a15073a1608ff00", "mode": "Exclusive"}
			{"start": "073a15053a150100", "end": "083a15023a160bb800", "mode": "Exclusive"}
			{"start": "053a15033a16058b00", "end": "073a15033a160bb800", "mode": "Exclusive"}
			{"start": "033a15093a150100", "end": "043a15073a160bb800", "mode": "Exclusive"}
			{"start": "013a15023a150100", "end": "033a15023a160bb800", "mode": "Exclusive"}
			{"start": "013a15073a150100", "end": "023a15073a160bb800", "mode": "Exclusive"}
			{"start": "093a15093a1605d800", "end": "0a3a150a3a1602af00", "mode": "Exclusive"}
			{"start": "013a150a3a150100", "end": "023a150a3a160bb800", "mode": "Exclusive"}
			{"start": "053a15073a150100", "end": "083a15033a160bb800", "mode": "Exclusive"}
			{"start": "093a15033a150100", "end": "0a3a15033a160bb800", "mode": "Exclusive"}
			{"start": "013a15053a150100", "end": "033a15053a160bb800", "mode": "Exclusive"}
			{"start": "053a15083a1602ed00", "end": "073a15083a160b7c00", "mode": "Exclusive"}
			{"start": "023a15023a16056900", "end": "043a15013a1602ed00", "mode": "Exclusive"}
			{"start": "0a3a150a3a1602b000", "end": "0a3a150a3a160bb800", "mode": "Exclusive"}
			{"start": "053a15043a16026300", "end": "053a15043a160ba200", "mode": "Exclusive"}
			{"start": "053a15013a1602b300", "end": "073a15013a160b4200", "mode": "Exclusive"}
			{"start": "013a15033a160b7e00", "end": "043a15023a160bb800", "mode": "Exclusive"}
			{"start": "023a15053a160b3d00", "end": "043a15043a1608ca00", "mode": "Exclusive"}
			{"start": "073a15083a160b7d00", "end": "083a15053a16090700", "mode": "Exclusive"}
			{"start": "053a150a3a150100", "end": "083a15063a160bb800", "mode": "Exclusive"}
			{"start": "093a15043a16088800", "end": "0a3a15043a16060700", "mode": "Exclusive"}
			{"start": "053a15023a150100", "end": "073a15013a160bb800", "mode": "Exclusive"}`
			for _, r := range strings.Split(values, "\n") {
				v := &target{}
				json.MustUnmarshal([]byte(r), v)
				_, err := l.Lock(ctx, tableID, [][]byte{[]byte(v.Start), []byte(v.End)}, []byte("txn1"), option)
				require.NoError(t, err)
				vv, err := l.getLockTable(context.Background(), 0, tableID)
				require.NoError(t, err)
				lt := vv.(*localLockTable)
				lt.mu.Lock()
				var keys []string
				lt.mu.store.Iter(func(b []byte, l Lock) bool {
					keys = append(keys, fmt.Sprintf("%s(%p)", string(b), l.holders))
					return true
				})
				lt.mu.Unlock()
			}
		},
	)
}

func TestRangeLockConflict(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*1000)
			defer cancel()

			tableID := uint64(10)
			txnID1 := []byte{1}
			txnID2 := []byte{2}

			cases := []struct {
				rows        [][]byte
				g           pb.Granularity
				hasConflict bool
				ranges      [][]byte
			}{
				{
					rows:        [][]byte{{3}},
					g:           pb.Granularity_Row,
					hasConflict: false,
					ranges:      [][]byte{{1}, {2}},
				},
				{
					rows:        [][]byte{{3}},
					g:           pb.Granularity_Row,
					hasConflict: true,
					ranges:      [][]byte{{1}, {3}},
				},
				{
					rows:        [][]byte{{3}},
					g:           pb.Granularity_Row,
					hasConflict: true,
					ranges:      [][]byte{{1}, {4}},
				},
				{
					rows:        [][]byte{{3}},
					g:           pb.Granularity_Row,
					hasConflict: true,
					ranges:      [][]byte{{3}, {4}},
				},
				{
					rows:        [][]byte{{3}},
					g:           pb.Granularity_Row,
					hasConflict: false,
					ranges:      [][]byte{{4}, {5}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: false,
					ranges:      [][]byte{{1}, {2}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: true,
					ranges:      [][]byte{{1}, {3}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: true,
					ranges:      [][]byte{{1}, {4}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: true,
					ranges:      [][]byte{{3}, {4}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: true,
					ranges:      [][]byte{{3}, {5}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: true,
					ranges:      [][]byte{{3}, {6}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: true,
					ranges:      [][]byte{{5}, {6}},
				},
				{
					rows:        [][]byte{{3}, {5}},
					g:           pb.Granularity_Range,
					hasConflict: false,
					ranges:      [][]byte{{6}, {7}},
				},
			}

			for _, c := range cases {
				mustAddTestLock(
					t,
					ctx,
					l,
					tableID,
					txnID1,
					c.rows,
					c.g)

				var wg sync.WaitGroup
				wg.Add(1)
				fn := func() {
					defer func() {
						require.NoError(t, l.Unlock(ctx, txnID2, timestamp.Timestamp{}))
						wg.Done()
					}()
					mustAddTestLock(
						t,
						ctx,
						l,
						tableID,
						txnID2,
						c.ranges,
						pb.Granularity_Range)
				}

				if !c.hasConflict {
					fn()
					require.NoError(t, l.Unlock(ctx, txnID1, timestamp.Timestamp{}))
				} else {
					go fn()
					waitWaiters(t, l, tableID, c.rows[0], 1)
					require.NoError(t, l.Unlock(ctx, txnID1, timestamp.Timestamp{}))
				}

				wg.Wait()
			}
		})
}

func TestLockedTSIsLastCommittedTS(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()

			tableID := uint64(10)
			v, err := l.getLockTableWithCreate(context.Background(), 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			lt := v.(*localLockTable)
			lt.mu.Lock()
			lt.mu.tableCommittedAt = timestamp.Timestamp{PhysicalTime: 1}
			lt.mu.Unlock()

			txnID := []byte{1}
			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				txnID,
				[][]byte{{1}},
				pb.Granularity_Row)
			require.NoError(t, l.Unlock(ctx, txnID, timestamp.Timestamp{PhysicalTime: 0}))
			lt.mu.Lock()
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 1}, lt.mu.tableCommittedAt)
			lt.mu.Unlock()

			txnID = []byte{2}
			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				txnID,
				[][]byte{{1}},
				pb.Granularity_Row)
			require.NoError(t, l.Unlock(ctx, txnID, timestamp.Timestamp{PhysicalTime: 2}))
			lt.mu.Lock()
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 2}, lt.mu.tableCommittedAt)
			lt.mu.Unlock()

			txnID = []byte{3}
			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				txnID,
				[][]byte{{1}},
				pb.Granularity_Row)
			require.NoError(t, l.Unlock(ctx, txnID, timestamp.Timestamp{PhysicalTime: 1}))
			lt.mu.Lock()
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 2}, lt.mu.tableCommittedAt)
			lt.mu.Unlock()

			txnID = []byte{4}
			res, err := l.Lock(ctx, tableID, [][]byte{{1}}, txnID, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.NoError(t, err)
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 2}, res.Timestamp)
		})
}

func TestLockedTSIsLastCommittedTSWithRange(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()

			tableID := uint64(10)
			v, err := l.getLockTableWithCreate(context.Background(), 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			lt := v.(*localLockTable)
			lt.mu.Lock()
			lt.mu.tableCommittedAt = timestamp.Timestamp{PhysicalTime: 1}
			lt.mu.Unlock()

			txnID := []byte{1}
			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				txnID,
				[][]byte{{1}, {2}},
				pb.Granularity_Range)
			require.NoError(t, l.Unlock(ctx, txnID, timestamp.Timestamp{PhysicalTime: 0}))
			lt.mu.Lock()
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 1}, lt.mu.tableCommittedAt)
			lt.mu.Unlock()

			txnID = []byte{2}
			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				txnID,
				[][]byte{{1}, {2}},
				pb.Granularity_Range)
			require.NoError(t, l.Unlock(ctx, txnID, timestamp.Timestamp{PhysicalTime: 2}))
			lt.mu.Lock()
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 2}, lt.mu.tableCommittedAt)
			lt.mu.Unlock()

			txnID = []byte{3}
			mustAddTestLock(
				t,
				ctx,
				l,
				tableID,
				txnID,
				[][]byte{{1}, {2}},
				pb.Granularity_Range)
			require.NoError(t, l.Unlock(ctx, txnID, timestamp.Timestamp{PhysicalTime: 1}))
			lt.mu.Lock()
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 2}, lt.mu.tableCommittedAt)
			lt.mu.Unlock()

			txnID = []byte{4}
			res, err := l.Lock(ctx, tableID, [][]byte{{1}, {2}}, txnID, pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.NoError(t, err)
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 2}, res.Timestamp)
		})
}

func Test15608(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			s1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()

			option := newTestRowExclusiveOptions()
			rows := newTestRows(1)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			txn3 := newTestTxnID(3)
			table := uint64(10)

			// txn1 hold lock
			_, err := s1.Lock(ctx, table, rows, txn1, option)
			require.NoError(t, err, err)

			v, err := s1.getLockTable(context.Background(), 0, table)
			require.NoError(t, err)
			lt := v.(*localLockTable)
			lt.options.beforeCloseFirstWaiter = func(c *lockContext) {
				c.txn.Unlock()
				defer c.txn.Lock()

				// txn3 hold lock
				_, err = s1.Lock(ctx, table, rows, txn3, option)
				require.NoError(t, err, err)
			}

			// txn2 wait for lock, is first waiter
			wg := sync.WaitGroup{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				option := newTestRowExclusiveOptions()
				_, _ = s1.Lock(ctx, table, rows, txn2, option)
			}()

			waitWaiters(t, s1, table, rows[0], 1)

			// unlock txn1 and txn2
			require.NoError(t, s1.Unlock(ctx, txn2, timestamp.Timestamp{}))
			require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

			wg.Wait()

			checkLock(t, lt, rows[0], [][]byte{txn3}, nil, nil)
			require.NoError(t, s1.Unlock(ctx, txn3, timestamp.Timestamp{}))
		})
}

func TestLocalNeedUpgrade(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1"},
		time.Second*10,
		func(_ *lockTableAllocator, s []*service) {
			table := uint64(1)
			s1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(),
				time.Second*10)
			defer cancel()
			rows := newTestRows(1, 2, 3, 4, 5)
			txnID := newTestTxnID(1)
			_, err := s1.Lock(ctx, table, rows, txnID, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			})
			assert.Error(t, err)
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade))
		},
		func(c *Config) {
			c.MaxLockRowCount = 3
			c.MaxFixedSliceSize = 4
		},
	)
}

func TestCannotHungIfRangeConflictWithRowMultiTimes(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10,
			)
			defer cancel()

			tableID := uint64(10)
			add := func(
				txn []byte,
				rows [][]byte,
				g pb.Granularity,
			) {
				mustAddTestLock(
					t,
					ctx,
					l,
					tableID,
					txn,
					rows,
					g,
				)
			}

			// workflow
			//
			// txn1 lock k4
			//      k4: holder(txn1) waiters()
			//
			// txn3 lock [k1, k4], wait at k4
			//      k4: holder(txn1) waiters(txn3)
			//
			// txn1 unlock, notify txn3 ------------------|
			//      k4: holder() waiters(txn3)            |
			//                                            |
			// txn2 lock range k2, k3                     |
			//      k2: holder(txn2) waiters()            |
			//      k3: holder(txn2) waiters()            |
			//      k4: holder() waiters(txn3)            |
			//                                            |
			// txn3 lock [k1, k4] retry, wait at k2 <-----|
			//      k2: holder(txn2) waiters(txn3)
			//      k3: holder(txn2) waiters()
			//      k4: holder() waiters(txn3)
			//
			// txn4 lock k2, wait at k2 --------------------------------|
			//      k2: holder(txn2) waiters(txn3, txn4)                |
			//      k3: holder(txn2) waiters()                          |
			//      k4: holder() waiters(txn3)                          |
			//                                                          |
			//                                                          |
			// txn2 unlock, notify txn3, txn4                           |
			//      k2: holder(txn2) waiters(txn3, txn4) -> deleted     |
			//      k3: holder(txn2) waiters()           -> deleted     |
			//      k4: holder() waiters(txn3)                          |
			//                                                          |
			// txn4 lock k2 retry <-------------------------------------|
			//      k2: holder(txn4) waiters(txn3)
			//      k4: holder() waiters(txn3)
			//
			// txn3 lock [k1, k4] retry, wait at k2
			//      k2: holder(txn4) waiters(txn3)
			//      k4: holder() waiters(txn3)
			//
			// txn4 lock k4, wait txn3
			//      k2: holder(txn4) waiters()
			//      k4: holder() waiters(txn3, txn4)

			// txn1 hold row1
			txn1 := []byte{1}
			txn2 := []byte{2}
			txn3 := []byte{3}
			txn4 := []byte{4}

			key2 := newTestRows(2)
			key4 := newTestRows(4)
			range23 := newTestRows(2, 3)
			range14 := newTestRows(1, 4)

			txn2Locked := make(chan struct{})
			txn4WaitAt2 := make(chan struct{})
			txn4GetLockAt1 := make(chan struct{})
			startTxn3 := make(chan struct{})
			txn3WaitAt2 := make(chan struct{})
			txn3WaitAt2Again := make(chan struct{})
			txn3WaitAt4 := make(chan struct{})
			txn3NotifiedAt4 := make(chan struct{})
			var once sync.Once

			// txn1 lock k4
			add(txn1, key4, pb.Granularity_Row)
			close(startTxn3)

			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)
			txn3WaitTimes := 0
			lt.options.beforeWait = func(c *lockContext) func() {
				if bytes.Equal(c.txn.txnID, txn3) {
					return func() {
						if txn3WaitTimes == 0 {
							// txn3 wait at key4
							close(txn3WaitAt4)
							txn3WaitTimes++
							return
						}

						if txn3WaitTimes == 1 {
							close(txn3WaitAt2)
							txn3WaitTimes++
							return
						}

						if txn3WaitTimes == 2 {
							// step10: txn4 retry lock and wait at key2 again
							close(txn3WaitAt2Again)
							txn3WaitTimes++
							return
						}
					}
				}

				if bytes.Equal(c.txn.txnID, txn4) {
					return func() {
						once.Do(func() {
							close(txn4WaitAt2)
						})
					}
				}

				return func() {}
			}

			txn3NotifiedTimes := 0
			lt.options.afterWait = func(c *lockContext) func() {
				if bytes.Equal(c.txn.txnID, txn3) {
					return func() {
						if txn3NotifiedTimes == 0 {
							// txn1 closed and txn3 get notified
							close(txn3NotifiedAt4)
							txn3NotifiedTimes++
							<-txn2Locked
							return
						}

						if txn3NotifiedTimes == 1 {
							<-txn4GetLockAt1
						}
					}
				}
				return func() {}
			}

			var wg sync.WaitGroup
			wg.Add(5)

			go func() {
				defer wg.Done()
				<-startTxn3
				// txn3 lock range [k1, k4]
				add(txn3, range14, pb.Granularity_Range)
			}()

			go func() {
				defer wg.Done()
				<-txn3WaitAt4
				// txn1 unlock
				require.NoError(t, l.Unlock(ctx, txn1, timestamp.Timestamp{}))
			}()

			go func() {
				defer wg.Done()
				<-txn3NotifiedAt4
				// txn2 lock range [k3, k3]
				add(txn2, range23, pb.Granularity_Range)
				close(txn2Locked)
			}()

			go func() {
				defer wg.Done()
				<-txn3WaitAt2
				// txn4 lock k2
				add(txn4, key2, pb.Granularity_Row)
				close(txn4GetLockAt1)
				<-txn3WaitAt2Again

				// txn4 lock k4
				add(txn4, key4, pb.Granularity_Row)

				require.NoError(t, l.Unlock(ctx, txn4, timestamp.Timestamp{}))
			}()

			go func() {
				defer wg.Done()
				<-txn4WaitAt2
				require.NoError(t, l.Unlock(ctx, txn2, timestamp.Timestamp{}))
			}()

			wg.Wait()
		},
	)
}

func TestUnlockLockNotHeldByCurrentTxn(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			// Create two different transactions
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			rows := newTestRows(1)

			// Add lock with txn1
			mustAddTestLock(
				t,
				ctx,
				s,
				table,
				txn1,
				rows,
				pb.Granularity_Row)

			// Create a cowSlice for the unlock call
			ls, err := newCowSlice(lt.fsp, rows)
			require.NoError(t, err)
			defer ls.close()

			// Get txn2 and add it to the active txn holder
			txn2Active := s.activeTxnHolder.getActiveTxn(txn2, true, "")
			require.NotNil(t, txn2Active)

			// Add the same bind to txn2's hold locks to ensure bind is not changed
			txn2Active.Lock()
			err = txn2Active.lockAdded(0, lt.bind, rows, lt.logger)
			require.NoError(t, err)
			txn2Active.Unlock()

			// Try to unlock with txn2
			// This should trigger the fatal error
			require.Panics(t, func() {
				lt.unlock(
					txn2Active,
					ls,
					timestamp.Timestamp{},
				)
			}, "should panic when trying to unlock a lock not held by current transaction")
		},
	)
}

type target struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

// TestExclusiveHolderMustBlockSharedRequests verifies that when an Exclusive
// waiter is promoted to holder (after all Shared holders release), the lock
// entry's mode is correctly updated from Shared to Exclusive, so subsequent
// Shared requests are blocked.
//
// Without the setMode fix, the lock entry's mode stays Shared after the
// Exclusive waiter is promoted (because Lock is a value type and addHolder
// operates on a copy), allowing new Shared requests to slip through.
func TestExclusiveHolderMustBlockSharedRequests(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			rows := newTestRows(1)
			txn1 := newTestTxnID(1) // Shared holder
			txn2 := newTestTxnID(2) // Exclusive waiter → holder
			txn3 := newTestTxnID(3) // Shared requester (should be blocked)

			// Step 1: txn1 acquires Shared lock
			_, err := s.Lock(ctx, table, rows, txn1, pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
			})
			require.NoError(t, err)

			// Step 2: txn2 requests Exclusive lock → blocked (waiter)
			c2 := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, rows, txn2, pb.LockOptions{
					Mode:     pb.LockMode_Exclusive,
					Sharding: pb.Sharding_None,
					Policy:   pb.WaitPolicy_Wait,
				})
				c2 <- err
			}()
			waitWaiters(t, s, table, rows[0], 1)

			// Step 3: txn1 releases Shared lock → txn2 promoted to Exclusive holder
			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
			require.NoError(t, <-c2)

			// Step 4: txn3 requests Shared lock → must be blocked
			c3 := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, rows, txn3, pb.LockOptions{
					Mode:     pb.LockMode_Shared,
					Sharding: pb.Sharding_None,
					Policy:   pb.WaitPolicy_Wait,
				})
				c3 <- err
			}()
			waitWaiters(t, s, table, rows[0], 1)

			// Verify txn3 is still waiting (not immediately granted)
			select {
			case <-c3:
				t.Fatal("Shared request should be blocked by Exclusive holder")
			case <-time.After(100 * time.Millisecond):
				// Expected: txn3 is blocked
			}

			// Cleanup: release txn2 → txn3 can proceed
			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
			require.NoError(t, <-c3)
			require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
		},
	)
}

func TestSharedReaderUpgradeWaitsForPeer(t *testing.T) {
	const table = uint64(10)
	getRunner(false)(t, table, func(ctx context.Context, s *service, owner *localLockTable) {
		for _, tc := range []struct {
			name string
			keys [][]byte
			read pb.LockOptions
		}{
			{"row", [][]byte{{2}}, newTestRowSharedOptions()},
			{"covering range", [][]byte{{1}, {3}}, newTestRangeSharedOptions()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(ctx)
				reader, writer, other := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
				defer func() {
					cancel()
					for _, txn := range [][]byte{reader, writer, other} {
						assert.NoError(t, s.Unlock(context.Background(), txn, timestamp.Timestamp{}))
					}
				}()
				for _, id := range [][]byte{reader, writer} {
					_, err := s.Lock(ctx, table, tc.keys, id, tc.read)
					require.NoError(t, err)
				}
				point := [][]byte{{2}}
				write := newTestRowExclusiveOptions()
				write.Policy = pb.WaitPolicy_FastFail
				_, err := s.Lock(ctx, table, point, writer, write)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "upgrade with a peer: %v", err)

				done := make(chan error, 1)
				go func() {
					_, err := s.Lock(ctx, table, point, writer, newTestRowExclusiveOptions())
					done <- err
				}()
				require.NoError(t, waitLocalWaiters(owner, tc.keys[len(tc.keys)-1], 1))
				_, err = s.Lock(ctx, table, point, reader, newTestRowExclusiveOptions())
				require.ErrorIs(t, err, ErrDeadLockDetected)
				require.NoError(t, s.Unlock(ctx, reader, timestamp.Timestamp{}))
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("sole reader did not upgrade")
				}
				read := newTestRowSharedOptions()
				read.Policy = pb.WaitPolicy_FastFail
				_, err = s.Lock(ctx, table, point, writer, read)
				require.NoError(t, err)
				_, err = s.Lock(ctx, table, point, other, read)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "shared re-entry lost exclusivity: %v", err)
				require.NoError(t, s.Unlock(ctx, writer, timestamp.Timestamp{}))
				_, err = s.Lock(ctx, table, point, other, read)
				require.NoError(t, err)
			})
		}
	})
}

func TestSharedReaderUpgradeRetryCancellation(t *testing.T) {
	const table = uint64(10)
	getRunner(false)(t, table, func(ctx context.Context, s *service, owner *localLockTable) {
		waitCtx, cancel := context.WithCancel(ctx)
		row := newTestRows(1, 2)
		sharedRow := row[1:]
		reader, writer, late := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		defer func() {
			cancel()
			for _, txn := range [][]byte{reader, writer, late} {
				assert.NoError(t, s.Unlock(context.Background(), txn, timestamp.Timestamp{}))
			}
		}()
		for _, id := range [][]byte{reader, writer} {
			_, err := s.Lock(ctx, table, sharedRow, id, newTestRowSharedOptions())
			require.NoError(t, err)
		}
		// Admit another reader while the upgrader has been notified but has
		// not resumed. A second wait must not retain the first queue entry.
		var once sync.Once
		owner.options.afterWait = func(*lockContext) func() {
			return func() {
				once.Do(func() {
					_, err := s.Lock(ctx, table, sharedRow, late, newTestRowSharedOptions())
					assert.NoError(t, err)
				})
			}
		}
		blocked := make(chan struct{}, 2)
		owner.options.beforeWait = func(*lockContext) func() {
			return func() { blocked <- struct{}{} }
		}
		done := make(chan error, 1)
		go func() {
			_, err := s.Lock(waitCtx, table, row, writer, newTestRowExclusiveOptions())
			done <- err
		}()
		wait := func() {
			select {
			case <-blocked:
			case <-ctx.Done():
				t.Fatal("upgrade did not block")
			}
		}
		wait()
		require.NoError(t, s.Unlock(ctx, reader, timestamp.Timestamp{}))
		wait()
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("upgrade did not cancel")
		}
		checkLock(t, owner, row[1], [][]byte{writer, late}, nil, nil)
		require.NoError(t, s.Unlock(ctx, late, timestamp.Timestamp{}))
		_, err := s.Lock(ctx, table, row, writer, newTestRowExclusiveOptions())
		require.NoError(t, err)
	})
}

func TestExactSharedRowLockPromotion(t *testing.T) {
	const table = uint64(10)
	getRunner(false)(t, table, func(ctx context.Context, s *service, _ *localLockTable) {
		rows := newTestRows(1)
		a, b, c := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
		shared := pb.LockOptions{
			Granularity: pb.Granularity_Row,
			ExactRows:   true,
			Mode:        pb.LockMode_Shared,
			Policy:      pb.WaitPolicy_FastFail,
		}
		exclusive := shared
		exclusive.Mode = pb.LockMode_Exclusive
		unlock := func(txn []byte) {
			require.NoError(t, s.Unlock(ctx, txn, timestamp.Timestamp{}))
		}

		_, err := s.Lock(ctx, table, rows, a, shared)
		require.NoError(t, err)
		defer unlock(a)
		_, err = s.Lock(ctx, table, rows, b, shared)
		require.NoError(t, err)
		defer unlock(b)

		_, err = s.Lock(ctx, table, rows, a, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "promotion while another reader holds the key: %v", err)
		unlock(b)

		_, err = s.Lock(ctx, table, rows, a, exclusive)
		require.NoError(t, err)
		_, err = s.Lock(ctx, table, rows, a, shared)
		require.NoError(t, err)
		_, err = s.Lock(ctx, table, rows, c, shared)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "a shared re-entry must preserve exclusivity: %v", err)
		unlock(a)

		_, err = s.Lock(ctx, table, rows, c, shared)
		require.NoError(t, err)
		unlock(c)
	})
}

func TestExactRowPromotionBehindQueuedPublisher(t *testing.T) {
	const table = uint64(10)
	a, b, committedReader := newTestTxnID(1), newTestTxnID(2), newTestTxnID(3)
	publisher := newTestTxnID(4)
	transactions := [][]byte{publisher, a, b, committedReader}
	readers := transactions[1:]
	runLockServiceTestsWithAdjustConfig(t, []string{"owner", "source"}, 10*time.Second, func(_ *lockTableAllocator, services []*service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		ownerService, s := services[0], services[1]
		defer func() {
			cancel()
			for _, id := range transactions {
				require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
			}
		}()
		rows := newTestRows(1)
		shared := newTestRowSharedOptions().WithExactRows()
		exclusive := newTestRowExclusiveOptions().WithExactRows()
		// Establish the lock table on another CN before the source transaction starts.
		pin := newTestTxnID(5)
		_, err := ownerService.Lock(ctx, table, rows, pin, exclusive)
		require.NoError(t, err)
		require.NoError(t, ownerService.Unlock(ctx, pin, timestamp.Timestamp{}))
		lockTable, err := ownerService.getLockTable(ctx, 0, table)
		require.NoError(t, err)
		owner := lockTable.(*localLockTable)
		var commit timestamp.Timestamp
		for _, id := range readers {
			result, err := s.Lock(ctx, table, rows, id, shared)
			require.NoError(t, err)
			commit = result.Timestamp.Next()
		}
		published := make(chan error, 1)
		go func() {
			_, err := s.Lock(ctx, table, rows, publisher, exclusive)
			published <- err
		}()
		require.NoError(t, waitLocalWaiters(owner, rows[0], 1))
		type outcome struct {
			result pb.Result
			err    error
		}
		promoted := make(chan outcome, 1)
		go func() {
			result, err := s.Lock(ctx, table, rows, a, exclusive)
			promoted <- outcome{result, err}
		}()
		require.NoError(t, waitLocalWaiters(owner, rows[0], 2))
		found, waiting, err := s.GetWaitingList(ctx, a)
		require.NoError(t, err)
		require.True(t, found)
		require.NotEmpty(t, waiting)
		for _, w := range waiting {
			require.Equal(t, publisher, w.TxnID, "a promoter cannot be waiting on itself")
		}
		_, err = s.Lock(ctx, table, rows, b, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected), "second simultaneous promotion: %v", err)
		require.NoError(t, s.Unlock(ctx, b, timestamp.Timestamp{}))
		require.NoError(t, s.Unlock(ctx, committedReader, commit))
		select {
		case p := <-promoted:
			require.NoError(t, p.err)
			require.True(t, p.result.HasPrevCommit)
			require.Equal(t, commit, p.result.Timestamp)
		case <-ctx.Done():
			t.Fatal("last shared holder did not promote")
		}
		require.NoError(t, s.Unlock(ctx, a, timestamp.Timestamp{}))
		select {
		case err := <-published:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("publisher did not acquire the row after promotion released it")
		}
	}, func(cfg *Config) {
		// The raw lockservice fixture has no frontend transaction client.
		if cfg.ServiceID == "source" {
			cfg.TxnIterFunc = func(visit func([]byte) bool) {
				for _, id := range transactions {
					if !visit(id) {
						break
					}
				}
			}
		}
	})
}

func TestExactSharedReadersResumeWhenQueuedWriterCancels(t *testing.T) {
	const table = uint64(10)
	getRunner(false)(t, table, func(ctx context.Context, s *service, owner *localLockTable) {
		ctx, cancel := context.WithCancel(ctx)
		holder, writer := newTestTxnID(1), newTestTxnID(2)
		readers := [][]byte{newTestTxnID(3), newTestTxnID(4)}
		defer func() {
			cancel()
			for _, id := range append(readers, holder, writer) {
				require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
			}
		}()
		rows := newTestRows(1)
		shared := newTestRowSharedOptions().WithExactRows()
		_, err := s.Lock(ctx, table, rows, holder, shared)
		require.NoError(t, err)

		writerCtx, cancelWriter := context.WithCancel(ctx)
		defer cancelWriter()
		published := make(chan error, 1)
		go func() {
			_, err := s.Lock(writerCtx, table, rows, writer, newTestRowExclusiveOptions().WithExactRows())
			published <- err
		}()
		require.NoError(t, waitLocalWaiters(owner, rows[0], 1))

		read := make(chan error, len(readers))
		for i, id := range readers {
			go func() {
				_, err := s.Lock(ctx, table, rows, id, shared)
				read <- err
			}()
			require.NoError(t, waitLocalWaiters(owner, rows[0], i+2))
		}
		cancelWriter()
		require.ErrorIs(t, <-published, context.Canceled)
		for range readers {
			select {
			case err := <-read:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("readers did not share the row after the queued writer canceled")
			}
		}
	})
}

// TestSharedAfterExclusiveRelease verifies that when an Exclusive holder
// releases and a Shared waiter is promoted, the lock entry's mode is correctly
// updated from Exclusive to Shared, so subsequent Shared requests are allowed.
func TestSharedAfterExclusiveRelease(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(ctx context.Context, s *service, lt *localLockTable) {
			rows := newTestRows(1)
			txn1 := newTestTxnID(1) // Exclusive holder
			txn2 := newTestTxnID(2) // Shared waiter → holder
			txn3 := newTestTxnID(3) // Shared requester (should be allowed)

			// Step 1: txn1 acquires Exclusive lock
			mustAddTestLock(t, ctx, s, table, txn1, rows, pb.Granularity_Row)

			// Step 2: txn2 requests Shared lock → blocked
			c2 := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, rows, txn2, pb.LockOptions{
					Mode:     pb.LockMode_Shared,
					Sharding: pb.Sharding_None,
					Policy:   pb.WaitPolicy_Wait,
				})
				c2 <- err
			}()
			waitWaiters(t, s, table, rows[0], 1)

			// Step 3: txn1 releases Exclusive lock → txn2 promoted to Shared holder
			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
			require.NoError(t, <-c2)

			// Step 4: txn3 requests Shared lock → must be allowed (not blocked)
			c3 := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, rows, txn3, pb.LockOptions{
					Mode:     pb.LockMode_Shared,
					Sharding: pb.Sharding_None,
					Policy:   pb.WaitPolicy_Wait,
				})
				c3 <- err
			}()

			select {
			case err := <-c3:
				require.NoError(t, err) // Expected: txn3 granted immediately
			case <-time.After(3 * time.Second):
				t.Fatal("Shared request should be allowed when only Shared holders exist")
			}

			// Cleanup
			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
			require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
		},
	)
}

// TestRangeLockModeUpgradeUpdatesBothEnds verifies that when a waiter is promoted
// to holder with a different mode (e.g., Shared -> Exclusive), both ends of the
// range lock (range-start and range-end) are updated to the new mode.
// This tests the setModePairedRangeLock helper.
func TestRangeLockModeUpgradeUpdatesBothEnds(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			tableID := uint64(10)
			rangeStart := []byte{1}
			rangeEnd := []byte{5}
			rangeRows := [][]byte{rangeStart, rangeEnd}

			sharedOpt := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
			}
			exclusiveOpt := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// Step 1: txn1 acquires Shared range lock
			txn1 := newTestTxnID(1)
			_, err := l.Lock(ctx, tableID, rangeRows, txn1, sharedOpt)
			require.NoError(t, err)

			// Verify both ends are Shared
			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)

			lt.mu.RLock()
			startLock, ok1 := lt.mu.store.Get(rangeStart)
			endLock, ok2 := lt.mu.store.Get(rangeEnd)
			lt.mu.RUnlock()
			require.True(t, ok1, "range-start should exist")
			require.True(t, ok2, "range-end should exist")
			require.True(t, startLock.isShared(), "range-start should be Shared initially")
			require.True(t, endLock.isShared(), "range-end should be Shared initially")

			// Step 2: txn2 requests Exclusive range lock → blocked
			txn2 := newTestTxnID(2)
			txn2Done := make(chan struct{}, 1)
			go func() {
				_, err := l.Lock(ctx, tableID, rangeRows, txn2, exclusiveOpt)
				require.NoError(t, err)
				txn2Done <- struct{}{}
			}()
			time.Sleep(100 * time.Millisecond)

			// Step 3: txn1 releases → txn2 promoted to Exclusive holder
			require.NoError(t, l.Unlock(ctx, txn1, timestamp.Timestamp{PhysicalTime: 1}))
			select {
			case <-txn2Done:
			case <-time.After(5 * time.Second):
				t.Fatal("txn2 (Exclusive) did not acquire range lock in time")
			}

			// Step 4: Verify BOTH ends are now Exclusive (this is what setModePairedRangeLock fixes)
			lt.mu.RLock()
			startLock, ok1 = lt.mu.store.Get(rangeStart)
			endLock, ok2 = lt.mu.store.Get(rangeEnd)
			lt.mu.RUnlock()
			require.True(t, ok1, "range-start should exist after promotion")
			require.True(t, ok2, "range-end should exist after promotion")
			require.False(t, startLock.isShared(),
				"range-start should be Exclusive after Exclusive waiter promoted (setModePairedRangeLock)")
			require.False(t, endLock.isShared(),
				"range-end should be Exclusive after Exclusive waiter promoted (setModePairedRangeLock)")
			require.Equal(t, pb.LockMode_Exclusive, startLock.GetLockMode(),
				"range-start mode should be Exclusive")
			require.Equal(t, pb.LockMode_Exclusive, endLock.GetLockMode(),
				"range-end mode should be Exclusive")

			// Step 5: txn3 requests Shared range lock → should be blocked by Exclusive holder
			txn3 := newTestTxnID(3)
			txn3Done := make(chan struct{}, 1)
			go func() {
				_, err := l.Lock(ctx, tableID, rangeRows, txn3, sharedOpt)
				require.NoError(t, err)
				txn3Done <- struct{}{}
			}()

			select {
			case <-txn3Done:
				t.Fatal("txn3 (Shared) should be BLOCKED by txn2 (Exclusive range lock), " +
					"but it was granted. This means setModePairedRangeLock did not update both ends.")
			case <-time.After(500 * time.Millisecond):
				// Expected: txn3 is blocked
			}

			// Cleanup
			require.NoError(t, l.Unlock(ctx, txn2, timestamp.Timestamp{PhysicalTime: 2}))
			select {
			case <-txn3Done:
			case <-time.After(5 * time.Second):
				t.Fatal("txn3 did not acquire lock after txn2 released")
			}
			require.NoError(t, l.Unlock(ctx, txn3, timestamp.Timestamp{PhysicalTime: 3}))
		},
	)
}

// TestSetModePairedRangeLockDirect directly tests the setModePairedRangeLock helper
// by manually creating range locks and verifying the paired entry is updated.
func TestSetModePairedRangeLockDirect(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			tableID := uint64(10)
			rangeStart := []byte{1}
			rangeEnd := []byte{5}
			rangeRows := [][]byte{rangeStart, rangeEnd}

			sharedOpt := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
			}

			// Create a Shared range lock
			txn1 := newTestTxnID(1)
			_, err := l.Lock(ctx, tableID, rangeRows, txn1, sharedOpt)
			require.NoError(t, err)

			// Get the lock table and directly test setModePairedRangeLock
			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)

			// Test 1: Update range-start, verify range-end is also updated
			lt.mu.Lock()
			startLock, _ := lt.mu.store.Get(rangeStart)
			require.True(t, startLock.isLockRangeStart(), "should be range-start")
			require.True(t, startLock.isShared(), "should be Shared initially")

			// Simulate mode upgrade on range-start
			updatedStart, changed := startLock.setMode(pb.LockMode_Exclusive)
			require.True(t, changed, "mode should change from Shared to Exclusive")
			lt.mu.store.Add(rangeStart, updatedStart)

			// Call setModePairedRangeLock to update range-end
			lt.setModePairedRangeLock(rangeStart, updatedStart, pb.LockMode_Exclusive)

			// Verify range-end is now Exclusive
			endLock, _ := lt.mu.store.Get(rangeEnd)
			require.False(t, endLock.isShared(),
				"range-end should be Exclusive after setModePairedRangeLock called on range-start")
			lt.mu.Unlock()

			// Cleanup
			require.NoError(t, l.Unlock(ctx, txn1, timestamp.Timestamp{PhysicalTime: 1}))
		},
	)
}

// TestSetModePairedRangeLockFromRangeEnd tests setModePairedRangeLock when called
// from the range-end entry (backward scan to find range-start).
func TestSetModePairedRangeLockFromRangeEnd(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			tableID := uint64(10)
			rangeStart := []byte{1}
			rangeEnd := []byte{5}
			rangeRows := [][]byte{rangeStart, rangeEnd}

			sharedOpt := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
			}

			// Create a Shared range lock
			txn1 := newTestTxnID(1)
			_, err := l.Lock(ctx, tableID, rangeRows, txn1, sharedOpt)
			require.NoError(t, err)

			// Get the lock table and directly test setModePairedRangeLock from range-end
			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)

			// Test: Update range-end, verify range-start is also updated
			lt.mu.Lock()
			endLock, _ := lt.mu.store.Get(rangeEnd)
			require.True(t, endLock.isLockRangeEnd(), "should be range-end")
			require.True(t, endLock.isShared(), "should be Shared initially")

			// Simulate mode upgrade on range-end
			updatedEnd, changed := endLock.setMode(pb.LockMode_Exclusive)
			require.True(t, changed, "mode should change from Shared to Exclusive")
			lt.mu.store.Add(rangeEnd, updatedEnd)

			// Call setModePairedRangeLock to update range-start (backward scan)
			lt.setModePairedRangeLock(rangeEnd, updatedEnd, pb.LockMode_Exclusive)

			// Verify range-start is now Exclusive
			startLock, _ := lt.mu.store.Get(rangeStart)
			require.False(t, startLock.isShared(),
				"range-start should be Exclusive after setModePairedRangeLock called on range-end")
			lt.mu.Unlock()

			// Cleanup
			require.NoError(t, l.Unlock(ctx, txn1, timestamp.Timestamp{PhysicalTime: 1}))
		},
	)
}

// TestSetModePairedRangeLockRowLockNoOp verifies that setModePairedRangeLock
// is a no-op for row locks.
func TestSetModePairedRangeLockRowLockNoOp(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			tableID := uint64(10)
			rowKey := []byte{3}

			sharedOpt := newTestRowSharedOptions()

			// Create a Shared row lock
			txn1 := newTestTxnID(1)
			_, err := l.Lock(ctx, tableID, [][]byte{rowKey}, txn1, sharedOpt)
			require.NoError(t, err)

			// Get the lock table
			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)

			// Verify it's a row lock and call setModePairedRangeLock (should be no-op)
			lt.mu.Lock()
			rowLock, _ := lt.mu.store.Get(rowKey)
			require.True(t, rowLock.isLockRow(), "should be row lock")

			// This should be a no-op (early return)
			lt.setModePairedRangeLock(rowKey, rowLock, pb.LockMode_Exclusive)
			lt.mu.Unlock()

			// Cleanup
			require.NoError(t, l.Unlock(ctx, txn1, timestamp.Timestamp{PhysicalTime: 1}))
		},
	)
}

// TestRangeLockWithInterleavedRowLocks verifies that setModePairedRangeLock
// correctly scans past interleaved row locks to find the paired range entry.
// Row locks outside the range can coexist with range locks in the btree.
func TestRangeLockWithInterleavedRowLocks(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			tableID := uint64(10)
			// Use non-overlapping keys: row lock at key 0 (before range), range [1, 10]
			rowKey := []byte{0}
			rangeStart := []byte{1}
			rangeEnd := []byte{10}
			rangeRows := [][]byte{rangeStart, rangeEnd}

			sharedRangeOpt := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Shared,
				Policy:      pb.WaitPolicy_Wait,
			}
			exclusiveRangeOpt := pb.LockOptions{
				Granularity: pb.Granularity_Range,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}
			sharedRowOpt := newTestRowSharedOptions()

			// Step 1: txn1 acquires Shared row lock on key 0 (before the range)
			txn1 := newTestTxnID(1)
			_, err := l.Lock(ctx, tableID, [][]byte{rowKey}, txn1, sharedRowOpt)
			require.NoError(t, err)

			// Step 2: txn2 acquires Shared range lock [1, 10]
			txn2 := newTestTxnID(2)
			_, err = l.Lock(ctx, tableID, rangeRows, txn2, sharedRangeOpt)
			require.NoError(t, err)

			// Verify btree structure: [0:row] [1:range-start] [10:range-end]
			v, err := l.getLockTable(context.Background(), 0, tableID)
			require.NoError(t, err)
			lt := v.(*localLockTable)

			lt.mu.RLock()
			rowLock, ok1 := lt.mu.store.Get(rowKey)
			startLock, ok2 := lt.mu.store.Get(rangeStart)
			endLock, ok3 := lt.mu.store.Get(rangeEnd)
			lt.mu.RUnlock()
			require.True(t, ok1 && ok2 && ok3, "all three locks should exist")
			require.True(t, rowLock.isLockRow(), "should be row lock")
			require.True(t, startLock.isLockRangeStart(), "should be range-start")
			require.True(t, endLock.isLockRangeEnd(), "should be range-end")

			// Step 3: txn3 requests Exclusive range lock → blocked by txn2's Shared range lock
			txn3 := newTestTxnID(3)
			txn3Done := make(chan struct{}, 1)
			go func() {
				_, err := l.Lock(ctx, tableID, rangeRows, txn3, exclusiveRangeOpt)
				require.NoError(t, err)
				txn3Done <- struct{}{}
			}()
			time.Sleep(100 * time.Millisecond)

			// Step 4: txn2 releases range lock → txn3 promoted to Exclusive holder
			require.NoError(t, l.Unlock(ctx, txn2, timestamp.Timestamp{PhysicalTime: 1}))
			select {
			case <-txn3Done:
			case <-time.After(5 * time.Second):
				t.Fatal("txn3 (Exclusive) did not acquire range lock in time")
			}

			// Step 5: Verify both range-start and range-end are Exclusive
			// The row lock at key 0 should not interfere with setModePairedRangeLock
			lt.mu.RLock()
			startLock, _ = lt.mu.store.Get(rangeStart)
			endLock, _ = lt.mu.store.Get(rangeEnd)
			lt.mu.RUnlock()
			require.False(t, startLock.isShared(),
				"range-start should be Exclusive after promotion")
			require.False(t, endLock.isShared(),
				"range-end should be Exclusive after promotion")

			// Cleanup
			require.NoError(t, l.Unlock(ctx, txn1, timestamp.Timestamp{PhysicalTime: 2}))
			require.NoError(t, l.Unlock(ctx, txn3, timestamp.Timestamp{PhysicalTime: 3}))
		},
	)
}

func TestHandleLockConflictLockedLogOnMissingRangeKey(t *testing.T) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			reuse.RunReuseTests(func() {
				logger := getLogger("")
				events := newWaiterEvents(1, nil, nil, time.Second, nil, logger)
				defer events.close()

				lt := newLocalLockTable(
					pb.LockTable{Table: 1, ServiceID: "test"},
					nil,
					events,
					rt.Clock(),
					nil,
					logger,
				).(*localLockTable)

				txnID := []byte("txn1")
				fsp := newFixedSlicePool(2)
				txn := newActiveTxn(txnID, string(txnID), fsp, "")
				defer reuse.Free(txn, nil)

				waitTxn := pb.WaitTxn{TxnID: txnID, CreatedOn: "test"}
				w := acquireWaiter(waitTxn, "test", logger)

				staleKey := []byte{2}
				staleWaiters := newWaiterQueue()
				staleWaiters.init(logger)
				staleWaiters.put(w)
				lt.mu.store.Add(staleKey, Lock{
					createAt: time.Now(),
					holders:  newHolders(),
					waiters:  staleWaiters,
				})

				recreatedKey := []byte{99}
				recreatedHolders := newHolders()
				recreatedHolders.add(pb.WaitTxn{TxnID: []byte("recreated-holder"), CreatedOn: "test"})
				recreatedWaiters := newWaiterQueue()
				recreatedWaiters.init(logger)
				lt.mu.store.Add(recreatedKey, Lock{
					createAt: time.Now(),
					holders:  recreatedHolders,
					waiters:  recreatedWaiters,
				})

				nextConflictKey := []byte{1}
				holderTxnID := []byte("holder1")
				holderWaitTxn := pb.WaitTxn{TxnID: holderTxnID, CreatedOn: "test"}
				h := newHolders()
				h.add(holderWaitTxn)
				wq := newWaiterQueue()
				wq.init(logger)
				conflictWith := Lock{
					createAt: time.Now(),
					holders:  h,
					waiters:  wq,
				}
				lt.mu.store.Add(nextConflictKey, conflictWith)

				c := &lockContext{
					ctx:     context.Background(),
					txn:     txn,
					waitTxn: waitTxn,
					opts: LockOptions{
						LockOptions: pb.LockOptions{
							Granularity: pb.Granularity_Range,
							Mode:        pb.LockMode_Exclusive,
							Policy:      pb.WaitPolicy_Wait,
						},
					},
					w:                w,
					rangeLastWaitKey: recreatedKey,
					result:           pb.Result{},
				}

				// rangeLastWaitKey was removed by a range merge and recreated by
				// another txn without this waiter, but the waiter may still exist
				// in another stale no-holder lock queue.
				err := lt.handleLockConflictLocked(c, nextConflictKey, conflictWith)
				assert.NoError(t, err)
				assert.Equal(t, nextConflictKey, c.rangeLastWaitKey)
				_, ok := lt.mu.store.Get(staleKey)
				assert.False(t, ok)
				_, ok = lt.mu.store.Get(recreatedKey)
				assert.True(t, ok)

				nextLock, ok := lt.mu.store.Get(nextConflictKey)
				require.True(t, ok)
				assert.Equal(t, 1, nextLock.waiters.size())
			})
		},
	)
}

func TestExactRowDoesNotJoinSharedRange(t *testing.T) {
	const table = uint64(15)
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%t", remote), func(t *testing.T) {
			runner := getRunner(remote)
			runner(t, table, func(ctx context.Context, s *service, _ *localLockTable) {
				rangeOpts := pb.LockOptions{Granularity: pb.Granularity_Range, Mode: pb.LockMode_Shared}
				rangeTxn := newTestTxnID(4)
				_, err := s.Lock(ctx, table, [][]byte{{1}, {5}}, rangeTxn, rangeOpts)
				require.NoError(t, err)
				pointOpts := newTestRowSharedOptions().WithExactRows()
				pointOpts.Policy = pb.WaitPolicy_FastFail
				for _, key := range []byte{1, 3, 5} {
					txn := newTestTxnID(key + 10)
					_, err := s.Lock(ctx, table, [][]byte{{key}}, txn, pointOpts)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "key %d: %v", key, err)
					require.NoError(t, s.Unlock(ctx, txn, timestamp.Timestamp{}))
				}
				require.NoError(t, s.Unlock(ctx, rangeTxn, timestamp.Timestamp{}))
				pointTxn := newTestTxnID(20)
				_, err = s.Lock(ctx, table, [][]byte{{3}}, pointTxn, pointOpts)
				require.NoError(t, err)
				peer := newTestTxnID(22)
				_, err = s.Lock(ctx, table, [][]byte{{3}}, peer, pointOpts)
				require.NoError(t, err)
				require.NoError(t, s.Unlock(ctx, peer, timestamp.Timestamp{}))
				gapTxn := newTestTxnID(21)
				_, err = s.Lock(ctx, table, [][]byte{{4}}, gapTxn, newTestRowExclusiveOptions())
				require.NoError(t, err)
				require.NoError(t, s.Unlock(ctx, gapTxn, timestamp.Timestamp{}))
				require.NoError(t, s.Unlock(ctx, pointTxn, timestamp.Timestamp{}))
			})
		})
	}
}

func TestExactRowWireMode(t *testing.T) {
	for _, mode := range []pb.LockMode{pb.LockMode_Shared, pb.LockMode_Exclusive} {
		for _, exact := range []bool{false, true} {
			sent := pb.LockOptions{Mode: mode, ExactRows: exact, BypassLocalProxy: true}
			for _, method := range []pb.Method{pb.Method_Lock, pb.Method_ForwardLock} {
				req := pb.Request{Method: method, Lock: pb.LockRequest{Options: sent}}
				payload, err := req.Marshal()
				require.NoError(t, err)
				var received pb.Request
				require.NoError(t, received.Unmarshal(payload))
				require.Equal(t, sent, received.Lock.Options)
			}
		}
	}
}
