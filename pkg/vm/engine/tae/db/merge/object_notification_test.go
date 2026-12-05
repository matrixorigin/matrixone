// Copyright 2026 Matrix Origin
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

package merge

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

type fixedMergeClock struct{ Clock }

func (fixedMergeClock) Now() time.Time { return time.Unix(0, 0) }

func newObjectOpsTestScheduler(tables ...catalog.MergeTable) *MergeScheduler {
	return NewMergeScheduler(
		time.Minute,
		&dummyCatalogSource{initTables: tables},
		&dummyExecutor{},
		fixedMergeClock{Clock: NewStdClock()},
	)
}

func newObjectOpsTestTable(did, tid uint64) catalog.MergeTable {
	db := catalog.MockDBEntryWithAccInfo(did, tid)
	table := catalog.MockTableEntryWithDB(db, tid)
	return catalog.ToMergeTable(table)
}

func TestObjectOpsCoalescingMatchesLegacy(t *testing.T) {
	for _, count := range []int{1, objectOpsTriggerThreshold, objectOpsTriggerThreshold + 1, 13, 1000} {
		t.Run(fmt.Sprintf("count_%d", count), func(t *testing.T) {
			table := newObjectOpsTestTable(1, 1001)
			legacy := newObjectOpsTestScheduler(table)
			coalesced := newObjectOpsTestScheduler(table)
			for i := 0; i < count; i++ {
				legacy.handleObjectOps(table)
				coalesced.OnCreateNonAppendObject(table)
			}
			require.Len(t, coalesced.msgChan, 0)
			require.Len(t, coalesced.objectWake, 1)
			coalesced.drainPendingObjectOps()

			legacySupp := legacy.supps[table.ID()]
			coalescedSupp := coalesced.supps[table.ID()]
			require.Equal(t, legacySupp.objectOperations, coalescedSupp.objectOperations)
			require.Equal(t, legacySupp.nextDue, coalescedSupp.nextDue)
			require.True(t, legacySupp.todo.readyAt.Equal(coalescedSupp.todo.readyAt))
			require.Empty(t, coalesced.pendingObjectOps)

			coalesced.drainPendingObjectOps()
			require.Equal(t, legacySupp.objectOperations, coalescedSupp.objectOperations)
		})
	}
}

func TestObjectOpsCoalescingMultipleAndUnknownTables(t *testing.T) {
	first := newObjectOpsTestTable(1, 1001)
	second := newObjectOpsTestTable(1, 1002)
	unknown := newObjectOpsTestTable(1, 1999)
	legacy := newObjectOpsTestScheduler(first, second)
	coalesced := newObjectOpsTestScheduler(first, second)

	for i := 0; i < 17; i++ {
		legacy.handleObjectOps(first)
		coalesced.OnCreateNonAppendObject(first)
	}
	for i := 0; i < 4; i++ {
		legacy.handleObjectOps(second)
		coalesced.OnCreateNonAppendObject(second)
	}
	coalesced.OnCreateNonAppendObject(unknown)
	coalesced.drainPendingObjectOps()

	for _, table := range []catalog.MergeTable{first, second} {
		require.Equal(t,
			legacy.supps[table.ID()].objectOperations,
			coalesced.supps[table.ID()].objectOperations,
		)
		require.True(t,
			legacy.supps[table.ID()].todo.readyAt.Equal(coalesced.supps[table.ID()].todo.readyAt),
		)
	}
	// The unknown table was not dropped, so its operation is retained until
	// its registration arrives through the other channel.
	require.Len(t, coalesced.pendingObjectOps, 1)
	coalesced.handleAddTable(unknown)
	require.Empty(t, coalesced.pendingObjectOps)
	require.Equal(t, 1, coalesced.supps[unknown.ID()].objectOperations)
	require.Len(t, coalesced.msgChan, 0)
}

func TestObjectOpsUnknownDroppedTableDiscarded(t *testing.T) {
	table := &droppedMergeTable{MergeTable: newObjectOpsTestTable(1, 1999)}
	sched := newObjectOpsTestScheduler()
	sched.OnCreateNonAppendObject(table)
	sched.drainPendingObjectOps()
	require.Empty(t, sched.pendingObjectOps)
	require.Empty(t, sched.supps)
}

func TestObjectOpsDeferredSurvivesRestart(t *testing.T) {
	table := newObjectOpsTestTable(1, 1001)
	sched := NewMergeScheduler(
		time.Millisecond,
		&dummyCatalogSource{},
		&dummyExecutor{},
		NewStdClock(),
	)
	for i := 0; i < objectOpsTriggerThreshold+2; i++ {
		sched.OnCreateNonAppendObject(table)
	}
	sched.drainPendingObjectOps()
	require.Len(t, sched.pendingObjectOps, 1)

	sched.Start()
	require.Eventually(t, func() bool {
		return len(sched.objectWake) == 0
	}, 2*time.Second, 5*time.Millisecond)
	sched.Stop()
	require.Len(t, sched.pendingObjectOps, 1)

	sched.handleAddTable(table)
	require.Empty(t, sched.pendingObjectOps)
	require.Equal(t, 1, sched.supps[table.ID()].objectOperations)
}

func TestObjectOpsConcurrentProducers(t *testing.T) {
	first := newObjectOpsTestTable(1, 1001)
	second := newObjectOpsTestTable(1, 1002)
	coalesced := newObjectOpsTestScheduler(first, second)
	legacy := newObjectOpsTestScheduler(first, second)

	const workers = 8
	const iterations = 500
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				coalesced.OnCreateNonAppendObject(first)
				coalesced.OnCreateNonAppendObject(second)
			}
		}()
	}
	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case <-stopDrain:
				return
			default:
				coalesced.drainPendingObjectOps()
				time.Sleep(time.Millisecond)
			}
		}
	}()
	wg.Wait()
	close(stopDrain)
	drainWG.Wait()
	coalesced.drainPendingObjectOps()

	for _, table := range []catalog.MergeTable{first, second} {
		for i := 0; i < workers*iterations; i++ {
			legacy.handleObjectOps(table)
		}
		require.Equal(t,
			legacy.supps[table.ID()].objectOperations,
			coalesced.supps[table.ID()].objectOperations,
		)
	}
	require.Empty(t, coalesced.pendingObjectOps)
	require.Len(t, coalesced.msgChan, 0)
	require.LessOrEqual(t, len(coalesced.objectWake), 1)
}

func TestObjectOpsSurvivesRestart(t *testing.T) {
	table := newObjectOpsTestTable(1, 1001)
	sched := NewMergeScheduler(
		time.Millisecond,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&dummyExecutor{},
		NewStdClock(),
	)
	for i := 0; i < objectOpsTriggerThreshold+2; i++ {
		sched.OnCreateNonAppendObject(table)
	}
	require.Len(t, sched.pendingObjectOps, 1)

	sched.Start()
	require.Eventually(t, func() bool {
		sched.objectOpsMu.Lock()
		defer sched.objectOpsMu.Unlock()
		return len(sched.pendingObjectOps) == 0
	}, 2*time.Second, 5*time.Millisecond)
	sched.Stop()
	require.Equal(t, 1, sched.supps[table.ID()].objectOperations)

	sched.Start()
	time.Sleep(20 * time.Millisecond)
	sched.Stop()
	require.Equal(t, 1, sched.supps[table.ID()].objectOperations)
	require.Empty(t, sched.pendingObjectOps)
}

type mergeNotificationTestTable struct {
	catalog.MergeTable
	atRead       chan struct{}
	readReturned chan struct{}
	readOnce     sync.Once
	returnOnce   sync.Once
}

func (t *mergeNotificationTestTable) HasDropCommitted() bool {
	t.readOnce.Do(func() { close(t.atRead) })
	dropped := t.MergeTable.HasDropCommitted()
	t.returnOnce.Do(func() { close(t.readReturned) })
	return dropped
}

type mergeNotificationTestNotifier struct {
	catalog.MergeNotifierOnCatalog
	first   chan struct{}
	release chan struct{}
	gated   atomic.Bool
}

func (n *mergeNotificationTestNotifier) OnCreateNonAppendObject(table catalog.MergeTable) {
	if n.gated.CompareAndSwap(false, true) {
		close(n.first)
		<-n.release
	}
	n.MergeNotifierOnCatalog.OnCreateNonAppendObject(table)
}

func waitMergeNotification(t *testing.T, ch <-chan struct{}, phase string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %s", phase)
	}
}

func TestObjectNotificationDoesNotWaitForMsgChan(t *testing.T) {
	cata := catalog.MockCatalog(nil)
	defer cata.Close()
	txnMgr := txnbase.NewTxnManager(
		catalog.MockTxnStoreFactory(cata),
		catalog.MockTxnFactory(cata),
		types.NewMockHLCClock(1),
	)
	txnMgr.Start(context.Background())
	defer txnMgr.Stop()
	txnA, err := txnMgr.StartTxn(nil)
	require.NoError(t, err)
	txnB, err := txnMgr.StartTxn(nil)
	require.NoError(t, err)

	db := catalog.MockDBEntryWithAccInfo(1, 999)
	db.TestSetCatalog(cata)
	entryA := catalog.MockTableEntryWithDB(db, 1000)
	entryB := catalog.MockTableEntryWithDB(db, 1001)
	observedTable := &mergeNotificationTestTable{
		MergeTable:   catalog.ToMergeTable(entryA),
		atRead:       make(chan struct{}),
		readReturned: make(chan struct{}),
	}
	sched := NewMergeScheduler(
		time.Millisecond,
		&dummyCatalogSource{initTables: []catalog.MergeTable{observedTable}},
		&dummyExecutor{},
		NewStdClock(),
	)
	// A full legacy queue must not affect object creation or the scheduler's
	// ability to acquire the table read lock after the writer releases it.
	sched.msgChan = make(chan *MMsg, 1)
	sched.msgChan <- &MMsg{Kind: MMsgKindReservationReleased}
	notifier := &mergeNotificationTestNotifier{
		MergeNotifierOnCatalog: sched,
		first:                  make(chan struct{}),
		release:                make(chan struct{}),
	}
	cata.SetMergeNotifier(notifier)

	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(notifier.release) }) }
	defer release()
	var aErr, bErr error
	aFinished := make(chan struct{})
	bFinished := make(chan struct{})
	defer func() {
		release()
		sched.Stop()
	}()

	statsA := newTestObjectStats(t, 1, 2, 1024, 10, 1, nil, 0)
	go func() {
		_, aErr = entryA.CreateObject(txnA, &objectio.CreateObjOpt{Stats: statsA}, nil)
		close(aFinished)
	}()
	waitMergeNotification(t, notifier.first, "writer A notification")

	statsB := newTestObjectStats(t, 3, 4, 1024, 10, 1, nil, 0)
	go func() {
		_, bErr = entryB.CreateObject(txnB, &objectio.CreateObjOpt{Stats: statsB}, nil)
		close(bFinished)
	}()
	waitMergeNotification(t, bFinished, "writer B completion with full msgChan")
	require.NoError(t, bErr)

	sched.Start()
	waitMergeNotification(t, observedTable.atRead, "scheduler table read")
	release()
	waitMergeNotification(t, aFinished, "writer A completion")
	waitMergeNotification(t, observedTable.readReturned, "scheduler read completion")
	require.NoError(t, aErr)
	// The scheduler, rather than the test, may now drain the legacy queue.
	require.LessOrEqual(t, len(sched.msgChan), 1)
}
