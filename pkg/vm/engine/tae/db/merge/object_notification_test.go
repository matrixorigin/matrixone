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
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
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
			require.Equal(t, count%(objectOpsTriggerThreshold+1), coalescedSupp.objectOperations)
			require.Equal(t, legacySupp.objectOperations, coalescedSupp.objectOperations)
			require.Equal(t, legacySupp.nextDue, coalescedSupp.nextDue)
			require.True(t, legacySupp.todo.readyAt.Equal(coalescedSupp.todo.readyAt))
			require.Empty(t, coalesced.pendingObjectOps)

			coalesced.drainPendingObjectOps()
			require.Equal(t, legacySupp.objectOperations, coalescedSupp.objectOperations)
		})
	}
}

func TestObjectOpsCommandOrder(t *testing.T) {
	for _, command := range []string{"query", "pause", "patch", "manual_then_pause"} {
		t.Run(command, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const base = 5 * time.Second
				table := &reservationProbeTable{MergeTable: newObjectOpsTestTable(1, 1001)}
				clock := newFakeClock()
				source := &dummyCatalogSource{initTables: []catalog.MergeTable{table}}
				sched := NewMergeScheduler(base, source, &dummyExecutor{}, clock)
				sched.PatchTestRscController(&reservationProbeRSC{limit: 1 << 30})
				sched.Start()
				defer sched.Stop()
				synctest.Wait()
				clock.Advance(base)
				synctest.Wait()
				require.Equal(t, 2*base, requireQuery(t, sched, table).NextCheckDue)

				// Hold the loop in a previous reply so the next command runs
				// in the same dispatch batch, before the loop handles objectWake.
				gate := make(chan *QueryAnswer)
				sched.msgChan <- &MMsg{Kind: MMsgKindQuery, Value: MMsgQuery{Answer: gate}}
				synctest.Wait()
				release := sync.OnceFunc(func() {
					<-gate
					synctest.Wait()
				})
				defer release()
				if command == "manual_then_pause" {
					// Both commands precede the notifications, but the trigger
					// can consume all of them before the pause is dispatched.
					opts := NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Hour, DefaultLayerZeroOpts.CPoints)
					require.NoError(t, sched.SendTrigger(NewMMsgTaskTrigger(table).WithByUser(true).WithL0(opts)))
					sched.PauseTable(table)
				}
				for i := range objectOpsTriggerThreshold + 1 {
					stats := newTestObjectStats(t, int32(i), int32(i+1), 1<<20, 100, 0, nil, 0)
					table.stats = append(table.stats, stats)
					sched.OnCreateNonAppendObject(table)
				}
				switch command {
				case "query":
					var answer *QueryAnswer
					var err error
					go func() { answer, err = sched.Query(t.Context(), table) }()
					synctest.Wait()
					release()
					require.NoError(t, err)
					require.Equal(t, base, answer.NextCheckDue)
				case "pause":
					sched.PauseTable(table)
					release()
					require.Equal(t, 24*time.Hour, requireQuery(t, sched, table).NextCheckDue)
				case "manual_then_pause":
					release()
					answer := requireQuery(t, sched, table)
					require.False(t, answer.AutoMergeOn)
					require.Equal(t, 1, answer.DataMergeCnt, "next check in %s", answer.NextCheckDue)
					clock.Advance(base)
					synctest.Wait()
					require.Equal(t, 1, requireQuery(t, sched, table).DataMergeCnt)
				case "patch":
					// The patch expires before the next periodic check.
					opts := NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Hour, DefaultLayerZeroOpts.CPoints)
					patch := NewMMsgTaskTrigger(table).WithL0(opts).WithExpire(clock.Now().Add(2 * time.Second))
					require.NoError(t, sched.SendTrigger(patch))
					release()
					require.Equal(t, 1, requireQuery(t, sched, table).DataMergeCnt)
				}
			})
		})
	}
}

func TestObjectOpsPreserveEarlierDeadline(t *testing.T) {
	table := newObjectOpsTestTable(1, 1001)
	other := newObjectOpsTestTable(1, 1002)
	sched := newObjectOpsTestScheduler(table, other)
	supp := sched.supps[table.ID()]
	supp.nextDue = 2 * sched.baseInterval
	sched.OnCreateNonAppendObject(other)
	sched.OnCreateNonAppendObject(table)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table))
	require.Equal(t, 1, supp.objectOperations)
	require.Contains(t, sched.pendingObjectOps, other.ID())

	// Cross the threshold after the trigger, with one notification already counted.
	for range objectOpsTriggerThreshold {
		sched.OnCreateNonAppendObject(table)
	}
	// The global query is the mode-switch barrier for both tables.
	sched.handleQuery(MMsgQuery{Answer: make(chan *QueryAnswer, 1)})
	require.Empty(t, sched.pendingObjectOps)
	require.Equal(t, 1, sched.supps[other.ID()].objectOperations)
	require.Zero(t, supp.objectOperations)
	require.Equal(t, sched.baseInterval, supp.nextDue)
	require.Equal(t, sched.clock.Now(), supp.todo.readyAt)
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
	coalesced.handleTaskTrigger(NewMMsgTaskTrigger(unknown))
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

func TestObjectOpsWaitForRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pending := &mergeNotificationTestTable{
			MergeTable:   newObjectOpsTestTable(1, 1001),
			atRead:       make(chan struct{}),
			readReturned: make(chan struct{}),
		}
		active := newObjectOpsTestTable(1, 1002)
		source := &dummyCatalogSource{initTables: []catalog.MergeTable{active}}
		sched := NewMergeScheduler(time.Minute, source, &dummyExecutor{}, newFakeClock())
		sched.Start()
		defer sched.Stop()
		sched.OnCreateNonAppendObject(pending)
		synctest.Wait()

		// Interleave unrelated commands and wakes. A table awaiting commit
		// must not put its Catalog lock on another table's scheduling path.
		for range 3 {
			sched.OnCreateNonAppendObject(active)
			synctest.Wait()
			require.False(t, requireQuery(t, sched, active).NotExists)
			synctest.Wait()
		}
		select {
		case <-pending.atRead:
			t.Fatal("scheduler read an unregistered table's drop state")
		default:
		}

		sched.OnCreateNonAppendObject(pending)
		synctest.Wait()
		require.Empty(t, sched.changedTables, "only registration needs to wake this table")
		sched.OnCreateTableCommit(pending)
		require.False(t, requireQuery(t, sched, pending).NotExists)
		sched.Stop()
		require.Equal(t, 2, sched.supps[pending.ID()].objectOperations)
		require.Equal(t, 3, sched.supps[active.ID()].objectOperations)
		require.Empty(t, sched.pendingObjectOps)
	})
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
	t.Cleanup(sched.Stop)
	require.Eventually(t, func() bool {
		return len(sched.objectWake) == 0
	}, 2*time.Second, 5*time.Millisecond)
	sched.Stop()
	require.Len(t, sched.pendingObjectOps, 1)

	sched.handleAddTable(table)
	require.Empty(t, sched.pendingObjectOps)
	require.Equal(t, 1, sched.supps[table.ID()].objectOperations)
}

func TestObjectOpsAfterReplay(t *testing.T) {
	kept := newObjectOpsTestTable(1, 1001)
	dropped := newObjectOpsTestTable(1, 1002)
	created := newObjectOpsTestTable(1, 1003)
	orphan := newObjectOpsTestTable(1, 1004)
	sched := newObjectOpsTestScheduler(kept, dropped)
	original := sched.supps[kept.ID()]
	retired := sched.supps[dropped.ID()]
	for _, table := range []catalog.MergeTable{kept, dropped} {
		sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts))
	}
	require.Len(t, sched.pendingOneShots, 2)
	original.paused = true
	original.AddTask()
	for _, table := range []catalog.MergeTable{kept, created, orphan} {
		sched.OnCreateNonAppendObject(table)
	}
	sched.drainPendingObjectOps()
	require.Len(t, sched.pendingObjectOps, 2)

	source := &dummyCatalogSource{initTables: []catalog.MergeTable{kept, created}}
	require.NoError(t, sched.ReconcileAfterReplay(source.InitSource()))
	require.Len(t, sched.supps, 2)
	require.Len(t, sched.pq, 2)
	require.NotContains(t, sched.supps, dropped.ID())
	require.NotContains(t, sched.pendingOneShots, retired)
	require.Contains(t, sched.pendingOneShots, original)
	require.Same(t, original, sched.supps[kept.ID()])
	require.True(t, original.paused)
	require.EqualValues(t, 1, original.mergingTaskCnt.Load())
	require.Equal(t, 1, original.objectOperations)
	require.Equal(t, 1, sched.supps[created.ID()].objectOperations)
	require.Empty(t, sched.pendingObjectOps)
	require.Empty(t, sched.changedTables)

	sched.Start()
	defer sched.Stop()
	require.Error(t, sched.ReconcileAfterReplay(source.InitSource()))
	require.False(t, requireQuery(t, sched, kept).AutoMergeOn)
	require.False(t, requireQuery(t, sched, created).NotExists)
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
			case <-coalesced.objectWake:
				coalesced.drainPendingObjectOps()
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
	t.Cleanup(sched.Stop)
	require.Eventually(t, func() bool {
		sched.objectOpsMu.Lock()
		defer sched.objectOpsMu.Unlock()
		return len(sched.pendingObjectOps) == 0
	}, 2*time.Second, 5*time.Millisecond)
	sched.Stop()
	require.Equal(t, 1, sched.supps[table.ID()].objectOperations)

	sched.Start()
	// A reply proves the new loop has run its initial drain, even on a busy host.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	answer, err := sched.Query(ctx, table)
	require.NoError(t, err)
	require.False(t, answer.NotExists)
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

func newUnregisteredTable(t *testing.T, tableID uint64) (*MergeScheduler, *catalog.TableEntry, txnif.AsyncTxn) {
	cata := catalog.MockCatalog(nil)
	t.Cleanup(func() { cata.Close() })
	txnMgr := txnbase.NewTxnManager(
		catalog.MockTxnStoreFactory(cata),
		catalog.MockTxnFactory(cata),
		types.NewMockHLCClock(1),
	)
	txnMgr.Start(context.Background())
	t.Cleanup(txnMgr.Stop)
	txn, err := txnMgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := cata.CreateDBEntry("rollback_db", "", "", txn)
	require.NoError(t, err)
	entry, err := db.CreateTableEntryWithTableId(
		catalog.NewEmptySchema("rollback_test"), txn, nil, tableID,
	)
	require.NoError(t, err)
	sched := newObjectOpsTestScheduler()
	cata.SetMergeNotifier(sched)
	stats := newTestObjectStats(t, 1, 2, 1024, 10, 1, nil, 0)
	_, err = entry.CreateObject(txn, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)
	return sched, entry, txn
}

func TestObjectOpsRetireBeforeRegistration(t *testing.T) {
	for _, event := range []string{"rollback", "drop"} {
		t.Run(event, func(t *testing.T) {
			sched, entry, txn := newUnregisteredTable(t, 1001)
			table := catalog.ToMergeTable(entry)
			sched.drainPendingObjectOps()
			require.Len(t, sched.pendingObjectOps, 1)

			// Race more notifications with the terminal Catalog event.
			var writers sync.WaitGroup
			writers.Go(func() {
				for range 64 {
					sched.OnCreateNonAppendObject(table)
				}
			})
			if event == "rollback" {
				require.NoError(t, entry.PrepareRollback())
			} else {
				_, _, err := entry.GetDB().DropTableEntryByID(entry.ID, txn)
				require.NoError(t, err)
				require.False(t, table.IsMergeRetired(), "drop intent is not terminal")
				txn.GetStore().AddTxnEntry(entry)
				require.NoError(t, txn.Commit(t.Context()))
				require.True(t, table.HasDropCommitted())
			}
			writers.Wait()
			require.True(t, table.IsMergeRetired())
			require.Empty(t, sched.pendingObjectOps)
			require.Empty(t, sched.changedTables)

			// Late notifications and stale registrations cannot revive a table.
			sched.OnCreateNonAppendObject(table)
			sched.handleAddTable(table)
			sched.drainPendingObjectOps()
			require.Empty(t, sched.pendingObjectOps)
			require.Empty(t, sched.supps)
		})
	}
}
