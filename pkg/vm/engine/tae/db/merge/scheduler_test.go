// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package merge

import (
	"container/heap"
	"context"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/stretchr/testify/require"
)

type testRscController struct {
	limit    atomic.Int64
	reserved atomic.Int64
}

func newTestRscController(initLimit int64) *testRscController {
	c := &testRscController{}
	c.limit.Store(initLimit)
	return c
}

func (c *testRscController) Refresh() {}

func (c *testRscController) PrintUsage() {}

func (c *testRscController) Acquire(estMem int64) (int64, bool) {
	c.reserved.Add(estMem)
	return c.Available(), true
}

func (c *testRscController) Release(estMem int64) int64 {
	for {
		reserved := c.reserved.Load()
		next := reserved - estMem
		if next < 0 {
			next = 0
		}
		if c.reserved.CompareAndSwap(reserved, next) {
			if reserved < estMem {
				logutil.Warnf("testRscController: releaseResources: %d", estMem)
			}
			break
		}
	}
	return c.Available()
}

func (c *testRscController) Available() int64 {
	avail := c.limit.Load() - c.reserved.Load()
	if avail < 0 {
		return 0
	}
	return avail
}

type dummyExecutor struct{}

func (e *dummyExecutor) ExecuteFor(table catalog.MergeTable, task mergeTask) bool {
	if task.doneCB != nil {
		task.doneCB.OnExecDone(nil)
	}
	return true
}

type recordingExecutor struct {
	executed chan uint64
	overflow atomic.Bool
}

func (e *recordingExecutor) ExecuteFor(table catalog.MergeTable, task mergeTask) bool {
	if task.doneCB != nil {
		task.doneCB.OnExecDone(nil)
	}
	select {
	case e.executed <- table.ID():
	default:
		e.overflow.Store(true)
	}
	return true
}

type delayedCompletionExecutor struct {
	tasks chan mergeTask
}

func (e *delayedCompletionExecutor) ExecuteFor(_ catalog.MergeTable, task mergeTask) bool {
	e.tasks <- task
	return true
}

type dummyCatalogSource struct {
	settingsFn func() (*batch.Batch, func())
	initTables []catalog.MergeTable
}

func (c *dummyCatalogSource) InitSource() iter.Seq[catalog.MergeTable] {
	return func(yield func(catalog.MergeTable) bool) {
		for _, table := range c.initTables {
			if !yield(table) {
				return
			}
		}
	}
}

func (c *dummyCatalogSource) SetMergeNotifier(catalog.MergeNotifierOnCatalog) {}

var oneGoodOneBad = func() (*batch.Batch, func()) {
	bat := batch.NewWithSize(4)
	// first row with bad settings leading to parse error
	bat.Vecs[0] = vector.NewVec(types.T_uint32.ToType(), engine.MergeAllocator)
	vector.AppendFixed[uint32](bat.Vecs[0], 0, false, engine.MergeAllocator)
	bat.Vecs[1] = vector.NewVec(types.T_uint64.ToType(), engine.MergeAllocator)
	vector.AppendFixed[uint64](bat.Vecs[1], 1000, false, engine.MergeAllocator)
	bat.Vecs[2] = vector.NewVec(types.T_uint32.ToType(), engine.MergeAllocator)
	vector.AppendFixed[uint32](bat.Vecs[2], 0, false, engine.MergeAllocator)
	bat.Vecs[3] = vector.NewVec(types.T_json.ToType(), engine.MergeAllocator)
	json, _ := types.ParseStringToByteJson(`{"bad_settings": 100}`)
	vector.AppendByteJson(bat.Vecs[3], json, false, engine.MergeAllocator)

	// second row with good default settings
	vector.AppendFixed[uint32](bat.Vecs[0], 0, false, engine.MergeAllocator)
	vector.AppendFixed[uint64](bat.Vecs[1], 1001, false, engine.MergeAllocator)
	vector.AppendFixed[uint32](bat.Vecs[2], 0, false, engine.MergeAllocator)
	json, _ = types.ParseStringToByteJson(DefaultMergeSettings.String())
	vector.AppendByteJson(bat.Vecs[3], json, false, engine.MergeAllocator)

	bat.SetRowCount(2)

	return bat, func() { bat.Clean(engine.MergeAllocator) }
}

func (c *dummyCatalogSource) GetMergeSettingsBatchFn() func() (*batch.Batch, func()) {
	return c.settingsFn
}

// schedulerTestHangTimeout bounds every synchronization wait in this file. A
// wait that exceeds it is a hang, not CI load; keep every guard site on this
// one constant so they cannot drift apart.
const schedulerTestHangTimeout = 10 * time.Second

// waitOrFatal waits for one signal on ch or fails the test at the shared hang
// guard.
func waitOrFatal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	timer := time.NewTimer(schedulerTestHangTimeout)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatal(msg)
	}
}

func requireQuery(
	t *testing.T,
	sched *MergeScheduler,
	table catalog.MergeTable,
) *QueryAnswer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), schedulerTestHangTimeout)
	defer cancel()
	answer, err := sched.Query(ctx, table)
	require.NoError(t, err)
	return answer
}

type droppedMergeTable struct {
	catalog.MergeTable
	checked chan struct{}
	once    sync.Once
}

func (t *droppedMergeTable) HasDropCommitted() bool {
	if t.checked != nil {
		t.once.Do(func() { close(t.checked) })
	}
	return true
}

func TestHandleTaskTriggerNilPointerFixed(t *testing.T) {
	// Setup: Create a MergeScheduler with empty supps map
	scheduler := &MergeScheduler{
		supps:   make(map[uint64]*todoSupporter),
		msgChan: make(chan *MMsg, 4096),
		clock:   NewStdClock(),
	}

	db := catalog.MockDBEntryWithAccInfo(1, 999)
	table := catalog.MockTableEntryWithDB(db, 1000)
	mockTable := catalog.ToMergeTable(table)

	// Create a mock table with ID that doesn't exist in supps map
	// Create a trigger message with vacuum set
	msg := &MMsgTaskTrigger{
		table:  mockTable,
		vacuum: &VacuumOpts{},
	}

	// After the fix: This should NOT panic
	// The early nil check should return gracefully
	require.NotPanics(t, func() {
		scheduler.handleTaskTrigger(msg)
	}, "Should not panic after moving nil check before vacuum check")
}

func TestDoSchedNilSupporter(t *testing.T) {
	scheduler := &MergeScheduler{
		supps: make(map[uint64]*todoSupporter),
		clock: NewStdClock(),
	}

	db := catalog.MockDBEntryWithAccInfo(1, 999)
	table := catalog.MockTableEntryWithDB(db, 1000)
	mockTable := catalog.ToMergeTable(table)

	require.NotPanics(t, func() {
		scheduler.doSched(nil, &todoItem{table: mockTable})
	})

	todo := &todoItem{table: mockTable, readyAt: scheduler.clock.Now()}
	heap.Push(&scheduler.pq, todo)

	require.NotPanics(t, func() {
		scheduler.doSched(nil, todo)
	})
	require.Equal(t, 0, scheduler.pq.Len())
}

func TestScheduler(t *testing.T) {

	newTestTable := func(did, tid uint64) catalog.MergeTable {
		db := catalog.MockDBEntryWithAccInfo(did, tid)
		table := catalog.MockTableEntryWithDB(db, tid)
		return catalog.ToMergeTable(table)
	}

	dropped := &droppedMergeTable{
		MergeTable: newTestTable(1, 1003),
		checked:    make(chan struct{}),
	}
	tables := []catalog.MergeTable{
		newTestTable(1, 1001),
		newTestTable(1, 1002),
		dropped,
	}

	dummySource := &dummyCatalogSource{
		settingsFn: oneGoodOneBad,
		initTables: tables,
	}

	t1002TaskCnt := bigDataTaskCntThreshold + 1
	executor := &recordingExecutor{executed: make(chan uint64, t1002TaskCnt+2)}
	sched := NewMergeScheduler(
		1*time.Millisecond,
		dummySource,
		executor,
		NewStdClock(),
	)
	// Admission is part of scheduler behavior, but host memory pressure is not
	// an input to this unit test. A deterministic controller keeps the test from
	// silently changing meaning with the CI runner's cgroup state.
	sched.PatchTestRscController(newTestRscController(16 * mpool.GB))

	sched.Start()
	defer sched.Stop()

	{
		// switch on/off
		sched.PauseTable(tables[0])
		answer := requireQuery(t, sched, tables[0])
		require.Equal(t, answer.AutoMergeOn, false)
		sched.ResumeTable(tables[0])
		answer = requireQuery(t, sched, tables[0])
		require.Equal(t, answer.AutoMergeOn, true)
		// next check due will be 1s later because of the resume
		require.Greater(t, answer.NextCheckDue, 900*time.Millisecond)

		sched.PauseAll()
		answer = requireQuery(t, sched, nil)
		require.Equal(t, answer.GlobalAutoMergeOn, false)
		sched.ResumeAll()
		answer = requireQuery(t, sched, nil)
		require.Equal(t, answer.GlobalAutoMergeOn, true)
	}

	{
		// mock object create events to bring table1001 ahead
		for i := 0; i < 6; i++ {
			sched.OnCreateNonAppendObject(tables[0])
		}
		answer := requireQuery(t, sched, tables[0])
		require.Less(t, answer.NextCheckDue, 500*time.Millisecond)
	}

	t1004 := newTestTable(1, 1004)
	{
		// create new table
		sched.OnCreateTableCommit(t1004)
		answer := requireQuery(t, sched, t1004)
		require.Equal(t, answer.AutoMergeOn, true)

		sched.PauseTable(t1004)
		trigger := NewMMsgTaskTrigger(t1004).WithByUser(true)
		trigger.WithAssignedTasks([]mergeTask{
			{
				objs: []*objectio.ObjectStats{
					newTestObjectStats(t, 1, 2, 300*mpool.MB, 1000, 1, nil, 0),
				},
				note:  "assgined task 1",
				level: 1,
			},
		})
		sched.SendTrigger(trigger)

		// paused table will not user forced merge task
		// assert: answer.DataMergeCnt == 1

	}

	{
		// make merge task
		trigger := NewMMsgTaskTrigger(tables[1])
		assigns := []mergeTask{}
		for i := 0; i < t1002TaskCnt; i++ {
			assigns = append(assigns, mergeTask{
				objs: []*objectio.ObjectStats{
					newTestObjectStats(t, 1, 2, 300*mpool.MB, 1000, 1, nil, 0),
				},
				note:  "assgined task 1",
				level: 1,
			})
		}
		trigger.WithAssignedTasks(assigns)
		sched.SendTrigger(trigger)

		// assert: answer.DataMergeCnt == taskCnt & answer.BigDataAcc == 1
	}

	{
		// manual vacuum
		{
			// error
			opts := NewVacuumOpts()
			opts.testInject = &vacuumTestInject{
				err: moerr.NewInternalError(context.Background(), "test"),
			}
			trigger := NewMMsgTaskTrigger(tables[0]).WithByUser(true).WithVacuumCheck(opts)
			sched.SendTrigger(trigger)
		}

		opts2 := NewVacuumOpts()
		// A full batch asks for another scan after its merges finish.
		// This fixture injects one candidate; the rescan has its own test.
		opts2.HollowTopK = 2
		opts2.testInject = &vacuumTestInject{
			compactTask: []mergeTask{
				{
					objs: []*objectio.ObjectStats{
						newTestObjectStats(t, 1, 2, 30*mpool.MB, 1000, 1, nil, 0),
					},
					note:  "test",
					level: 1,
				},
			},
			tombstoneVacPercent: 0.6,
		}
		trigger := NewMMsgTaskTrigger(tables[0]).WithByUser(true).WithVacuumCheck(opts2)
		sched.SendTrigger(trigger)

		// assert: answer.DataMergeCnt == 1
	}

	{
		// test policy patch
		// Keep the patch alive beyond the test's hang guard. This block verifies
		// policy composition, not expiration; expiration has a separate fake-clock
		// test below.
		policyPatchExpiry := sched.clock.Now().Add(time.Hour)

		trigger := NewMMsgTaskTrigger(tables[0])
		trigger.WithL0(DefaultLayerZeroOpts.Clone().WithToleranceDegressionCurve(20, 1, 10*time.Second, [4]float64{0, 0, 0, 0}))
		trigger.WithLn(-1, 10, DefaultOverlapOpts.Clone().WithMinPointDepthPerCluster(4))
		trigger.WithTombstone(DefaultTombstoneOpts.Clone().WithL2Count(10))
		trigger.WithVacuumCheck(DefaultVacuumOpts.Clone().WithHollowTopK(20))
		trigger.WithExpire(policyPatchExpiry)
		sched.SendTrigger(trigger)

		answer := requireQuery(t, sched, tables[0])
		require.Contains(t, answer.Triggers, "L2C: 10")

		// merge existing patch
		sched.SendTrigger(
			NewMMsgTaskTrigger(tables[0]).
				WithExpire(policyPatchExpiry).
				WithTombstone(DefaultTombstoneOpts.Clone().WithL2Count(100)),
		)

		answer = requireQuery(t, sched, tables[0])
		require.Contains(t, answer.Triggers, "L2C: 100")
	}

	{
		// Wait on the executor boundary, not elapsed time. Receiving these events
		// proves that both scheduler loops, resource admission, and completion
		// accounting have handled every trigger under test.
		expected := map[uint64]int{
			t1004.ID():     1,
			tables[1].ID(): t1002TaskCnt,
			tables[0].ID(): 1,
		}
		remaining := 0
		for _, count := range expected {
			remaining += count
		}
		timer := time.NewTimer(schedulerTestHangTimeout)
		defer timer.Stop()
		for remaining > 0 {
			select {
			case tableID := <-executor.executed:
				require.Positive(t, expected[tableID], "unexpected merge for table %d", tableID)
				expected[tableID]--
				remaining--
			case <-timer.C:
				t.Fatalf("merge scheduler did not execute all tasks: remaining=%v", expected)
			}
		}
		require.False(t, executor.overflow.Load(), "merge executor observation buffer overflowed")

		answer := requireQuery(t, sched, t1004)
		require.Equal(t, answer.DataMergeCnt, 1)

		answer = requireQuery(t, sched, tables[1])
		require.Equal(t, answer.DataMergeCnt, t1002TaskCnt)
		require.Equal(t, answer.VaccumTrigCount, 1)

		answer = requireQuery(t, sched, tables[0])
		require.Equal(t, answer.DataMergeCnt, 1)
	}

	{
		// dropped table will be removed from scheduler
		waitOrFatal(t, dropped.checked,
			"merge scheduler did not inspect the dropped table")
		answer := requireQuery(t, sched, tables[2])
		require.Equal(t, answer.NotExists, true)
	}

}

func TestSchedulerQueryDeadlineUsesInjectedClock(t *testing.T) {
	clock := newFakeClock()
	db := catalog.MockDBEntryWithAccInfo(1, 1001)
	table := catalog.ToMergeTable(catalog.MockTableEntryWithDB(db, 1001))
	sched := NewMergeScheduler(time.Hour, &dummyCatalogSource{}, &dummyExecutor{}, clock)
	sched.handleAddTable(table)
	answer := make(chan *QueryAnswer, 1)
	for _, remaining := range []time.Duration{time.Hour, 0, -time.Second} {
		sched.handleQuery(MMsgQuery{Table: table, Answer: answer})
		require.Equal(t, remaining, (<-answer).NextCheckDue)
		if remaining == time.Hour {
			clock.Advance(time.Hour)
		} else {
			clock.Advance(time.Second)
		}
	}
}

// takeVacuumScan consumes only the I/O handoff, without advancing the main
// loop. Tests can independently control scan completion and result admission.
func takeVacuumScan(t *testing.T, sched *MergeScheduler, generation *mergeSchedulerGeneration) *vacuumScan {
	t.Helper()
	select {
	case msg := <-generation.ioChan:
		require.Equal(t, MMsgKindVacuumCheck, msg.Kind)
		scan := msg.Value.(*vacuumScan)
		require.Same(t, scan, sched.vacuumInFlight.Load())
		return scan
	default:
		t.Fatal("a vacuum scan must have been admitted")
		return nil
	}
}

func TestVacuumBackpressure(t *testing.T) {
	clock := newFakeClock()
	table, other := promotionTable(9010), promotionTable(9011)
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table, other}}, executor, clock)
	rc := newTestRscController(0)
	sched.PatchTestRscController(rc)
	gen := sched.generation.Load()
	supp, otherSupp := sched.supps[table.ID()], sched.supps[other.ID()]
	opts := NewVacuumOpts()
	opts.HollowTopK = 1
	opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 30*mpool.MB, 1000, 1, nil, 0),
	}}}}
	request := NewMMsgTaskTrigger(table).WithVacuumCheck(opts)
	// A prolonged shortage repeatedly receives notifications, but there is
	// exactly one lightweight intent and no object list or I/O work.
	for range 3600 {
		sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(opts))
		sched.doSched(gen, supp.todo)
		clock.Advance(time.Second)
	}
	require.Len(t, supp.triggers, 1)
	require.Empty(t, supp.triggers[0].assigns)
	require.Empty(t, gen.ioChan)
	require.Nil(t, sched.vacuumInFlight.Load())

	rc.limit.Store(6 * mpool.GB)
	// Even a full I/O queue must not block the main loop or retain a slot.
	for range cap(gen.ioChan) {
		gen.ioChan <- &MMsg{}
	}
	sched.doSched(gen, supp.todo)
	require.Nil(t, sched.vacuumInFlight.Load())
	require.Len(t, supp.triggers, 1)
	for range cap(gen.ioChan) {
		<-gen.ioChan
	}
	sched.doSched(gen, supp.todo)
	scan := takeVacuumScan(t, sched, gen)
	for range 100 {
		sched.handleTaskTrigger(request)
	}
	require.Len(t, supp.triggers, 1)
	ordinary := NewMMsgTaskTrigger(other).WithAssignedTasks([]mergeTask{{objs: []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 30*mpool.MB, 1000, 1, nil, 0),
	}}})
	sched.handleTaskTrigger(ordinary)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(other).WithVacuumCheck(NewVacuumOpts()))
	sched.doSched(gen, otherSupp.todo)
	require.Empty(t, gen.ioChan, "one in-flight scan globally")
	require.Len(t, executor.tasks, 1, "an occupied scan slot must not suppress normal merge work")
	ordinaryTask := <-executor.tasks
	ordinaryTask.doneCB.OnExecDone(nil)

	sched.ioVacuumCheck(scan)
	require.Len(t, scan.result, 1)
	sched.doSched(gen, otherSupp.todo)
	require.Empty(t, gen.ioChan, "an unread result still owns the slot")
	sched.handleVacuumResult(gen, <-scan.result)
	require.Nil(t, sched.vacuumInFlight.Load())
	require.Len(t, supp.triggers, 1, "a full batch requests another scan")
	require.Empty(t, supp.triggers[0].assigns)
	require.Len(t, executor.tasks, 1)
	task := <-executor.tasks
	t.Cleanup(func() { task.doneCB.OnExecDone(nil) })
	sched.doSched(gen, supp.todo)
	require.Empty(t, gen.ioChan, "cannot rescan a table before its merges complete")

	// Other tables can scan while this table's merge runs.
	sched.doSched(gen, otherSupp.todo)
	otherScan := takeVacuumScan(t, sched, gen)
	sched.ioVacuumCheck(otherScan)
	sched.handleVacuumResult(gen, <-otherScan.result)
	require.Empty(t, otherSupp.triggers)
	require.Nil(t, sched.vacuumInFlight.Load())

	task.doneCB.OnExecDone(nil)
	sched.handleReservationReleased()
	require.Zero(t, rc.reserved.Load())
	clock.Advance(max(0, supp.triggers[0].vacuumAfter.Sub(clock.Now())))
	sched.doSched(gen, supp.todo)
	scan = takeVacuumScan(t, sched, gen)
	// This time a scan completes after the memory gate closes. The generated
	// result is discarded and the lightweight request is preserved.
	rc.limit.Store(0)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(gen, <-scan.result)
	require.Nil(t, sched.vacuumInFlight.Load())
	require.Len(t, supp.triggers, 1)
	require.Empty(t, supp.triggers[0].assigns)
	require.Empty(t, executor.tasks)
	require.Zero(t, rc.reserved.Load())

	rc.limit.Store(6 * mpool.GB)
	sched.doSched(gen, supp.todo)
	scan = takeVacuumScan(t, sched, gen)
	sched.ioVacuumCheck(scan)
	// The table drops before the result is consumed.
	sched.handleAddTable(&droppedMergeTable{MergeTable: table})
	sched.handleVacuumResult(gen, <-scan.result)
	require.Nil(t, sched.vacuumInFlight.Load())
	require.Empty(t, executor.tasks)
	sched.doSched(gen, supp.todo)
	require.NotContains(t, sched.supps, table.ID())
	require.NotContains(t, sched.pendingOneShots, supp)
}

func TestSchedulerPolicyPatchExpirationUsesInjectedClock(t *testing.T) {
	clock := newFakeClock()
	db := catalog.MockDBEntryWithAccInfo(1, 1001)
	table := catalog.ToMergeTable(catalog.MockTableEntryWithDB(db, 1001))
	sched := NewMergeScheduler(
		time.Hour,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&dummyExecutor{},
		clock,
	)
	sched.PatchTestRscController(newTestRscController(16 * mpool.GB))

	expiresAt := clock.Now().Add(time.Minute)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).
		WithExpire(expiresAt).
		WithTombstone(DefaultTombstoneOpts.Clone().WithL2Count(10)))
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).
		WithExpire(expiresAt).
		WithTombstone(DefaultTombstoneOpts.Clone().WithL2Count(100)))

	supp := sched.supps[table.ID()]
	require.NotNil(t, supp)
	require.Len(t, supp.triggers, 1, "policy updates must merge in place")
	require.Equal(t, 100, supp.triggers[0].tomb.L2Count)

	// Expiration is strict: a patch remains valid at its deadline and is removed
	// only after the injected clock moves past it.
	clock.Advance(time.Minute)
	sched.doSched(nil, supp.todo)
	require.Len(t, supp.triggers, 1)

	clock.Advance(time.Nanosecond)
	sched.doSched(nil, supp.todo)
	require.Empty(t, supp.triggers)
}

func TestBusyVacuumSlotAllowsNormalPolicy(t *testing.T) {
	clock := newFakeClock()
	first := promotionTable(9012)
	other := &reservationProbeTable{MergeTable: promotionTable(9013), stats: []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 1*mpool.MB, 1000, 0, nil, 0),
		newTestObjectStats(t, 2, 3, 1*mpool.MB, 1000, 0, nil, 0),
	}}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{first, other}}, executor, clock)
	sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
	generation := newMergeSchedulerGeneration()
	otherSupp := sched.supps[other.ID()]
	otherSupp.baseTrigger = NewMMsgTaskTrigger(other).
		WithL0(NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Minute, [4]float64{}))
	sched.handleTaskTrigger(NewMMsgTaskTrigger(first).WithVacuumCheck(NewVacuumOpts()))
	sched.doSched(generation, sched.supps[first.ID()].todo)
	scan := takeVacuumScan(t, sched, generation)
	t.Cleanup(func() { sched.finishVacuum(scan) })

	sched.handleTaskTrigger(NewMMsgTaskTrigger(other).WithVacuumCheck(NewVacuumOpts()))
	sched.doSched(generation, otherSupp.todo)
	require.Same(t, scan, sched.vacuumInFlight.Load())
	require.Empty(t, generation.ioChan)
	require.Len(t, otherSupp.triggers, 1)
	require.Len(t, executor.tasks, 1, "normal policy must progress while vacuum is busy")
	task := <-executor.tasks
	require.Len(t, task.objs, 2)
	task.doneCB.OnExecDone(nil)
}

func TestVacuumBatchLimit(t *testing.T) {
	clock := newFakeClock()
	table := promotionTable(9014)
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
	sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]
	for _, byUser := range []bool{false, true} {
		opts := NewVacuumOpts().WithHollowTopK(20)
		sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(opts).WithByUser(byUser))
		sched.doSched(generation, supp.todo)
		scan := takeVacuumScan(t, sched, generation)
		want := maxVacuumBatchCandidates
		if byUser {
			want = opts.HollowTopK
		}
		require.Equal(t, want, scan.opts.HollowTopK)
		require.Equal(t, 20, opts.HollowTopK, "do not mutate the configured options")
		sched.ioVacuumCheck(scan)
		sched.handleVacuumResult(generation, <-scan.result)
		require.Empty(t, supp.triggers)
	}
}

func TestVacuumPolicyRequestExpiresBeforeScan(t *testing.T) {
	clock := newFakeClock()
	table := promotionTable(9014)
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
	sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).
		WithExpire(clock.Now().Add(time.Second)).WithVacuumCheck(NewVacuumOpts()))
	require.Len(t, supp.triggers, 2, "policy patch and its deferred scan intent")
	clock.Advance(2 * time.Second)
	sched.doSched(generation, supp.todo)
	require.Empty(t, generation.ioChan)
	require.Nil(t, sched.vacuumInFlight.Load())
	require.Empty(t, supp.triggers)
}

type blockingMergeTable struct {
	catalog.MergeTable
	item catalog.MergeTombstoneItem
}

func (t *blockingMergeTable) IterTombstoneItem() iter.Seq[catalog.MergeTombstoneItem] {
	return func(yield func(catalog.MergeTombstoneItem) bool) {
		yield(t.item)
	}
}

type blockingMergeTombstoneItem struct {
	stats       *objectio.ObjectStats
	createdAt   types.TS
	enteredOnce sync.Once
	entered     chan struct{}
	starts      chan struct{}
	release     chan struct{}
}

func (i *blockingMergeTombstoneItem) GetCreatedAt() types.TS {
	return i.createdAt
}

func (i *blockingMergeTombstoneItem) GetObjectStats() *objectio.ObjectStats {
	return i.stats
}

func (i *blockingMergeTombstoneItem) ForeachRowid(
	context.Context,
	any,
	func(types.Rowid, bool, int) error,
) error {
	i.enteredOnce.Do(func() {
		close(i.entered)
	})
	if i.starts != nil {
		i.starts <- struct{}{}
	}
	<-i.release
	return nil
}

func (i *blockingMergeTombstoneItem) MakeBufferBatch() (any, func()) {
	return struct{}{}, func() {}
}

func TestVacuumScanDoesNotBlockQueryOrStop(t *testing.T) {
	db := catalog.MockDBEntryWithAccInfo(1, 1001)
	baseTable := catalog.ToMergeTable(catalog.MockTableEntryWithDB(db, 1001))
	item := &blockingMergeTombstoneItem{
		stats:     newTestObjectStats(t, 1, 2, 2*options.DefaultMaxOsizeObjBytes, 1, 0, nil, 0),
		createdAt: types.BuildTS(time.Now().Add(-time.Hour).UnixNano(), 0),
		entered:   make(chan struct{}),
		starts:    make(chan struct{}, 2),
		release:   make(chan struct{}),
	}
	table := &blockingMergeTable{MergeTable: baseTable, item: item}
	sched := NewMergeScheduler(time.Hour,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&dummyExecutor{}, NewStdClock())
	sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
	sched.Start()
	var releaseOnce sync.Once
	releaseIO := func() { releaseOnce.Do(func() { close(item.release) }) }
	t.Cleanup(func() { releaseIO(); sched.Stop() })

	require.NoError(t, sched.SendTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts)))
	select {
	case <-item.starts:
	case <-time.After(schedulerTestHangTimeout):
		t.Fatal("vacuum I/O did not start")
	}
	generation := sched.generation.Load()
	oldScan := sched.vacuumInFlight.Load()
	require.NotNil(t, oldScan)

	// The previous implementation queued every notification into ioChan and
	// blocked the main loop when it filled. The new scan slot prevents that.
	for range cap(generation.ioChan) * 2 {
		require.NoError(t, sched.SendTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts)))
	}
	answer := requireQuery(t, sched, table)
	require.Equal(t, 1, strings.Count(answer.Triggers, "VacuumOpts{"))
	require.Empty(t, generation.ioChan)
	require.Same(t, oldScan, sched.vacuumInFlight.Load())

	stopDone := make(chan struct{})
	go func() { sched.Stop(); close(stopDone) }()
	select {
	case <-stopDone:
	case <-time.After(schedulerTestHangTimeout):
		t.Fatal("scheduler stop must not wait for a blocked I/O scan")
	}
	require.ErrorIs(t, oldScan.ctx.Err(), context.Canceled)

	// The old I/O mock deliberately ignores cancellation. The slot remains
	// occupied until the old worker actually exits, even across restart.
	sched.Start()
	newGeneration := sched.generation.Load()
	require.NotSame(t, generation, newGeneration)
	answer = requireQuery(t, sched, table)
	require.Equal(t, 1, strings.Count(answer.Triggers, "VacuumOpts{"))
	require.Same(t, oldScan, sched.vacuumInFlight.Load())
	require.Empty(t, newGeneration.ioChan)
	releaseIO()
	select {
	case <-item.starts:
	case <-time.After(schedulerTestHangTimeout):
		t.Fatal("the preserved request must resume after the old scan exits")
	}
}

func TestMergeConfigCommitOrderAndMetadataEvent(t *testing.T) {
	db := catalog.MockDBEntryWithAccInfo(1, 1001)
	table := catalog.ToMergeTable(catalog.MockTableEntryWithDB(db, 1001))
	sched := NewMergeScheduler(time.Hour,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&dummyExecutor{}, NewStdClock())
	sched.Start()
	t.Cleanup(sched.Stop)

	old := DefaultMergeSettings.Clone()
	old.L0MaxCountStart = 32
	newer := DefaultMergeSettings.Clone()
	newer.L0MaxCountStart = 99
	oldTS := types.BuildTS(100, 0)
	newTS := types.BuildTS(101, 0)
	require.NoError(t, sched.SendConfig(table.ID(), newer, newTS))
	want := requireQuery(t, sched, table).BaseTrigger
	require.NotEmpty(t, want)

	// ALTER emits another table-create event for the same table ID. It must
	// retain both the setting and its commit watermark.
	sched.OnCreateTableCommit(table)
	require.Equal(t, want, requireQuery(t, sched, table).BaseTrigger)
	require.NoError(t, sched.SendConfig(table.ID(), old, oldTS))
	require.Equal(t, want, requireQuery(t, sched, table).BaseTrigger)

	// A later delete blocks a delayed older set from resurrecting config.
	require.NoError(t, sched.SendConfig(table.ID(), nil, types.BuildTS(102, 0)))
	require.Empty(t, requireQuery(t, sched, table).BaseTrigger)
	require.NoError(t, sched.SendConfig(table.ID(), old, oldTS))
	require.Empty(t, requireQuery(t, sched, table).BaseTrigger)

	// UPDATE uses delete followed by set at the same commit timestamp.
	equalTS := types.BuildTS(103, 0)
	require.NoError(t, sched.SendConfig(table.ID(), nil, equalTS))
	require.NoError(t, sched.SendConfig(table.ID(), newer, equalTS))
	require.Equal(t, want, requireQuery(t, sched, table).BaseTrigger)

	invalid := DefaultMergeSettings.Clone()
	invalid.L0MaxCountDecayControl = nil
	require.Error(t, sched.SendConfig(table.ID(), invalid, types.BuildTS(104, 0)))
	require.Empty(t, requireQuery(t, sched, table).BaseTrigger)
	require.NoError(t, sched.SendConfig(table.ID(), old, oldTS))
	require.Empty(t, requireQuery(t, sched, table).BaseTrigger)
}

func TestCatalogNotificationBeforeFirstStart(t *testing.T) {
	db := catalog.MockDBEntryWithAccInfo(1, 1001)
	table := catalog.ToMergeTable(catalog.MockTableEntryWithDB(db, 1001))
	sched := NewMergeScheduler(time.Hour,
		&dummyCatalogSource{}, &dummyExecutor{}, NewStdClock())

	// WAL replay can commit a table after the initial scan, before Start.
	sched.OnCreateTableCommit(table)
	sched.Start()
	t.Cleanup(sched.Stop)
	require.False(t, requireQuery(t, sched, table).NotExists)
}

func TestStoppedGenerationIOCannotCrossRestart(t *testing.T) {
	source := &dummyCatalogSource{}
	sched := NewMergeScheduler(
		time.Hour,
		source,
		&dummyExecutor{},
		NewStdClock(),
	)
	sched.Start()
	stoppedGeneration := sched.generation.Load()
	sched.Stop()

	sched.Start()
	t.Cleanup(sched.Stop)
	currentGeneration := sched.generation.Load()
	require.NotSame(t, stoppedGeneration, currentGeneration)
	require.NotEqual(t, stoppedGeneration.ioChan, currentGeneration.ioChan)

	staleMsg := &MMsg{Kind: MMsgKindVacuumCheck}
	for range cap(stoppedGeneration.ioChan) * 4 {
		require.False(t, sched.sendIOForGeneration(stoppedGeneration, staleMsg))
	}
	require.Empty(t, stoppedGeneration.ioChan)
	require.Empty(t, currentGeneration.ioChan)

	// Simulate the exact race where an old callback passed its stop check and
	// completes the send only after Stop returned and a new generation started.
	// Its message stays on the stopped generation's private queue.
	var staleIOProcessed atomic.Bool
	stoppedGeneration.ioChan <- &MMsg{
		Kind: MMsgKindConfigBootstrap,
		Value: MMsgConfigBootstrap{
			ReadSettingsBatch: func() (*batch.Batch, func()) {
				staleIOProcessed.Store(true)
				return nil, func() {}
			},
		},
		generation: stoppedGeneration,
	}

	staleAnswer := make(chan *QueryAnswer, 1)
	sched.msgChan <- &MMsg{
		Kind:       MMsgKindQuery,
		Value:      MMsgQuery{Answer: staleAnswer},
		generation: stoppedGeneration,
	}
	_, err := sched.Query(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, staleAnswer)
	require.Never(t, staleIOProcessed.Load, 50*time.Millisecond, time.Millisecond)
	require.Empty(t, currentGeneration.ioChan)
}

func TestMergeCompletionAccountingSurvivesRestart(t *testing.T) {
	db := catalog.MockDBEntryWithAccInfo(1, 1001)
	table := catalog.ToMergeTable(catalog.MockTableEntryWithDB(db, 1001))
	source := &dummyCatalogSource{initTables: []catalog.MergeTable{table}}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	rc := newTestRscController(mpool.GB)
	sched := NewMergeScheduler(time.Hour, source, executor, NewStdClock())
	sched.PatchTestRscController(rc)
	sched.Start()
	t.Cleanup(sched.Stop)

	initialAvailable := rc.Available()
	require.NoError(t, sched.SendTrigger(
		NewMMsgTaskTrigger(table).WithAssignedTasks([]mergeTask{{
			objs: []*objectio.ObjectStats{
				newTestObjectStats(
					t,
					1,
					2,
					8*mpool.MB,
					1000,
					1,
					nil,
					0,
				),
			},
			note: "delayed completion across restart",
		}}),
	))

	var admitted mergeTask
	select {
	case admitted = <-executor.tasks:
	case <-time.After(time.Second):
		t.Fatal("merge task was not admitted")
	}
	require.Positive(t, admitted.eSize)
	answer, err := sched.Query(context.Background(), table)
	require.NoError(t, err)
	require.Equal(t, 1, answer.PendingMergeCnt)
	require.Equal(t, initialAvailable-int64(admitted.eSize), rc.Available())

	sched.Stop()
	sched.Start()

	admitted.doneCB.OnExecDone(nil)
	answer, err = sched.Query(context.Background(), table)
	require.NoError(t, err)
	require.Zero(t, answer.PendingMergeCnt)
	require.Equal(t, initialAvailable, rc.Available())

	// Completion observers are allowed to be notified only once. A duplicate
	// notification must not underflow the task count or release memory twice.
	admitted.doneCB.OnExecDone(nil)
	answer, err = sched.Query(context.Background(), table)
	require.NoError(t, err)
	require.Zero(t, answer.PendingMergeCnt)
	require.Equal(t, initialAvailable, rc.Available())
}

func TestTaskObserverAdmissionAndCompletionExactlyOnce(t *testing.T) {
	var calls atomic.Int64
	observer := &taskObserver{f: func() {
		calls.Add(1)
	}}

	const workers = 100
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				observer.Admit()
			} else {
				observer.OnExecDone(nil)
			}
		}()
	}
	wg.Wait()

	require.Equal(t, int64(1), calls.Load())
}

func TestLaunchPad(t *testing.T) {
	pad := newLaunchPad(NewStdClock())
	cata := catalog.MockCatalog(nil)
	db := catalog.MockDBEntryWithAccInfo(1, 1000)
	table := catalog.MockTableEntryWithDB(db, 1001)

	{
		// add objects to table

		//l0
		create := types.TS{}
		catalog.MockCreatedObjectEntry2List(table, cata, false, create.Next())
		catalog.MockCreatedObjectEntry2List(table, cata, false, create.Next())

		//l1
		for i := 0; i < 2; i++ {
			entry := catalog.MockCreatedObjectEntry2List(table, cata, false, create.Next())
			entry.SetLevel(1)
			zm := index.NewZM(types.T_int32.ToType().Oid, 0)
			zm.Update(int32(1))
			zm.Update(int32(2))
			objectio.SetObjectStatsSortKeyZoneMap(entry.GetObjectStats(), zm)
		}

		//l2
		for i := 0; i < 3; i++ {
			entry := catalog.MockCreatedObjectEntry2List(table, cata, false, create.Next())
			entry.SetLevel(2)
			zm := index.NewZM(types.T_int32.ToType().Oid, 0)
			zm.Update(int32(1))
			zm.Update(int32(2))
			objectio.SetObjectStatsSortKeyZoneMap(entry.GetObjectStats(), zm)
		}

		// l3 no zm to cause ln task error
		for i := 0; i < 3; i++ {
			entry := catalog.MockCreatedObjectEntry2List(table, cata, false, create.Next())
			entry.SetLevel(3)
		}

		// tombstone
		create = types.TS{}
		catalog.MockCreatedObjectEntry2List(table, cata, true, create.Next())
		catalog.MockCreatedObjectEntry2List(table, cata, true, create.Next())
	}

	trigger := DefaultTrigger.Clone()
	trigger.table = catalog.ToMergeTable(table)
	{
		trigger.assigns = []mergeTask{
			{
				objs: []*objectio.ObjectStats{
					newTestObjectStats(t, 1, 2, 40*mpool.MB, 1000, 1, nil, 0),
					newTestObjectStats(t, 1, 2, 40*mpool.MB, 1000, 1, nil, 0),
					newTestObjectStats(t, 1, 2, 40*mpool.MB, 1000, 1, nil, 0),
					newTestObjectStats(t, 1, 2, 40*mpool.MB, 1000, 1, nil, 0),
				},
				note: "test1",
			},
			{
				objs: []*objectio.ObjectStats{},
				note: "test2 should be removed",
			},
		}
		// prevent ln and l0 task
		trigger.startlv = 0
		trigger.endlv = 10
		trigger.l0.End = 5
		trigger.ln.MinPointDepthPerCluster = 5
	}

	pad.InitWithTrigger(trigger, time.Now())

	require.Equal(t, 2, len(pad.leveledObjects[0]))
	require.Equal(t, 2, len(pad.leveledObjects[1]))
	require.Equal(t, 3, len(pad.leveledObjects[2]))

	rc := rscthrottler.NewMemThrottler("TestLaunchPad", 1,
		rscthrottler.WithAllowOutOfLimitAcquire(),
		rscthrottler.WithConstLimit(100*mpool.MB),
	)

	tasks := pad.gatherByTrigger(context.Background(), trigger, time.Now(), rc)
	require.Equal(t, 1, len(tasks))
	require.Contains(t, tasks[0].note, "test1")
	require.Contains(t, tasks[0].note, "reduce")

}

func TestXxx(t *testing.T) {
	now := time.Now().AddDate(0, 0, 3)
	t.Log(now.UnixNano(), " // ", now)
}

func mergeTableWithBlockRows(id uint64, rows uint32) catalog.MergeTable {
	table := promotionTable(id).(catalog.TNMergeTable)
	table.GetLastestSchema(false).Extra.BlockMaxRows = rows
	return table
}

func TestLaunchPadUsesTableBlockMaxRows(t *testing.T) {
	objects := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 16<<20, 16384, 1, nil, 0),
		newTestObjectStats(t, 3, 4, 16<<20, 16384, 1, nil, 0),
		newTestObjectStats(t, 5, 6, 16<<20, 16384, 1, nil, 0),
		newTestObjectStats(t, 7, 8, 16<<20, 16384, 1, nil, 0),
	}
	for _, tc := range []struct {
		name  string
		table catalog.MergeTable
		want  int
		size  int
	}{
		{"large", mergeTableWithBlockRows(9511, 16384), 2, 93257728},
		{"small", mergeTableWithBlockRows(9511, 1000), 4, 119406592},
		{"standard", mergeTableWithBlockRows(9511, 8192), 4, 119406592},
		{"default", mergeTableWithBlockRows(9511, 0), 4, 119406592},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pad := newLaunchPad(newFakeClock())
			trigger := NewMMsgTaskTrigger(tc.table).WithAssignedTasks([]mergeTask{{objs: objects}})
			tasks := pad.gatherByTrigger(t.Context(), trigger, pad.clock.Now(), newTestRscController(192<<20))
			require.Len(t, tasks, 1)
			require.Len(t, tasks[0].objs, tc.want)
			require.Equal(t, tc.size, tasks[0].eSize)
		})
	}
}

func TestLaunchPadCapacityAcrossGatherPaths(t *testing.T) {
	for _, tc := range []struct {
		name  string
		table catalog.MergeTable
		want  int
		size  int
	}{
		{"zero", mergeTableWithBlockRows(9511, 0), 4, 119406592},
		{"large", mergeTableWithBlockRows(9511, 16384), 2, 93257728},
	} {
		for _, path := range []string{"l0", "ln", "tombstone"} {
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				objects := make([]*objectio.ObjectStats, 0, 4)
				for i := range 4 {
					objects = append(objects, newTestObjectStats(t, 1, 100, 16<<20, 16384, 0, nil, uint16(i)))
				}
				pad := newLaunchPad(newFakeClock())
				pad.table = tc.table
				pad.lastMergeTime = time.Hour
				rc := newTestRscController(192 << 20)
				switch path {
				case "l0":
					pad.leveledObjects[0] = objects
					opts := NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Hour, [4]float64{})
					pad.gatherL0Tasks(t.Context(), opts, rc)
				case "ln":
					pad.leveledObjects[1] = objects
					pad.gatherLnTasks(t.Context(), NewOverlapOptions().WithMinPointDepthPerCluster(2), 1, 1, rc)
				case "tombstone":
					pad.tombstoneStats = objects
					pad.gatherTombstoneTasks(t.Context(), NewTombstoneOpts().WithOneShot(true), rc)
				}
				require.Len(t, pad.revisedResults, 1)
				require.Len(t, pad.revisedResults[0].objs, tc.want)
				require.Equal(t, tc.size, pad.revisedResults[0].eSize)
			})
		}
	}
}

func TestVacuumPausedTableManualRequestProgress(t *testing.T) {
	for _, when := range []string{"before-request", "before-schedule", "after-busy"} {
		t.Run(when, func(t *testing.T) {
			clock := newFakeClock()
			first, table := promotionTable(9951), promotionTable(9952)
			sched := NewMergeScheduler(time.Second,
				&dummyCatalogSource{initTables: []catalog.MergeTable{first, table}}, &dummyExecutor{}, clock)
			sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
			generation := newMergeSchedulerGeneration()
			firstSupp, supp := sched.supps[first.ID()], sched.supps[table.ID()]

			sched.handleTaskTrigger(NewMMsgTaskTrigger(first).WithVacuumCheck(NewVacuumOpts()))
			sched.doSched(generation, firstSupp.todo)
			busy := takeVacuumScan(t, sched, generation)

			if when == "before-request" {
				sched.handleSwitch(MMsgSwitch{Table: table, On: false})
			}
			auto := NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts())
			manual := NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts()).WithByUser(true)
			sched.handleTaskTrigger(auto)
			sched.handleTaskTrigger(manual)
			if when == "before-schedule" {
				sched.handleSwitch(MMsgSwitch{Table: table, On: false})
			}
			sched.schedulePendingVacuum(generation, clock.Now())
			require.Empty(t, generation.ioChan)
			require.Len(t, supp.triggers, 2)
			if when == "after-busy" {
				sched.handleSwitch(MMsgSwitch{Table: table, On: false})
			}
			ordinaryDue := supp.todo.readyAt
			sched.ioVacuumCheck(busy)
			sched.handleVacuumResult(generation, <-busy.result)
			sched.schedulePendingVacuum(generation, clock.Now())
			require.Equal(t, ordinaryDue, supp.todo.readyAt)
			scan := takeVacuumScan(t, sched, generation)
			require.Same(t, manual, scan.trigger, "a paused auto request cannot hide runnable manual work")
			sched.ioVacuumCheck(scan)
			sched.handleVacuumResult(generation, <-scan.result)
			require.Equal(t, []*MMsgTaskTrigger{auto}, supp.triggers)
			sched.schedulePendingVacuum(generation, clock.Now())
			require.Empty(t, generation.ioChan)
			require.Nil(t, sched.vacuumInFlight.Load())
		})
	}
}

func TestVacuumPolicyPatchDeadlineAndOptions(t *testing.T) {
	clock := newFakeClock()
	table := promotionTable(9953)
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
	sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]

	expires := clock.Now().Add(10 * time.Minute)
	opts := NewVacuumOpts().WithCheckBigOnly(false).WithStartScore(25)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithExpire(expires).WithVacuumCheck(opts))
	sched.doSched(generation, supp.todo)
	scan := takeVacuumScan(t, sched, generation)
	require.Equal(t, *opts, scan.opts)
	require.Equal(t, expires, scan.trigger.retryUntil)

	// Renewal/shortening of a live patch updates the scan deadline without
	// discarding work if its captured options have not changed.
	shorter := clock.Now().Add(2 * time.Second)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithExpire(shorter).WithTombstone(NewTombstoneOpts()))
	require.NoError(t, scan.ctx.Err())
	require.Same(t, scan.trigger, supp.triggers[1])
	require.Equal(t, shorter, scan.trigger.retryUntil)
	require.Equal(t, *opts, *scan.trigger.vacuum)

	// A change to actual scan options invalidates the captured result.
	changed := opts.Clone().WithStartScore(30)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithExpire(shorter).WithVacuumCheck(changed))
	require.ErrorIs(t, scan.ctx.Err(), context.Canceled)
	require.Same(t, scan.trigger, supp.triggers[1])
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	sched.doSched(generation, supp.todo)
	scan = takeVacuumScan(t, sched, generation)
	require.Equal(t, *changed, scan.opts)
	require.Equal(t, shorter, scan.trigger.retryUntil)

	clock.Advance(3 * time.Second)
	sched.pruneExpiredManualRetries(clock.Now())
	require.ErrorIs(t, scan.ctx.Err(), context.Canceled)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	sched.doSched(generation, supp.todo)
	require.Empty(t, supp.triggers)
	require.Nil(t, sched.vacuumInFlight.Load())
}

func TestVacuumAdmissionBackoffAllowsSameTableMerge(t *testing.T) {
	clock := newFakeClock()
	table := &reservationProbeTable{MergeTable: promotionTable(9954), stats: []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, mpool.MB, 1000, 0, nil, 0),
		newTestObjectStats(t, 2, 3, mpool.MB, 1000, 0, nil, 0),
	}}
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(600 * mpool.MB),
		budget:            400 * mpool.MB, decisions: make(chan reservationProbeDecision, 8),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]
	supp.baseTrigger = NewMMsgTaskTrigger(table).
		WithL0(NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Minute, [4]float64{}))
	opts := NewVacuumOpts().WithHollowTopK(2)
	opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: []*objectio.ObjectStats{
		newTestObjectStats(t, 3, 4, 200*mpool.MB, 8192, 1, nil, 0),
	}}}}
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(opts))
	sched.doSched(generation, supp.todo)
	scan := takeVacuumScan(t, sched, generation)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	decision := <-rc.decisions
	require.False(t, decision.granted)
	require.Greater(t, decision.ask, rc.budget)
	require.Empty(t, executor.tasks)
	require.Len(t, supp.triggers, 1)
	cooldown := supp.triggers[0].vacuumAfter
	require.Equal(t, vacuumDenialBackoff, cooldown.Sub(clock.Now()))
	require.Empty(t, supp.triggers[0].assigns)
	require.False(t, supp.todo.readyAt.After(clock.Now()), "ordinary merge gets an immediate turn")

	sched.doSched(generation, supp.todo)
	require.Empty(t, generation.ioChan)
	require.Len(t, executor.tasks, 1, "same table L0 must be admitted despite the denied scan")
	require.True(t, (<-rc.decisions).granted)
	task := <-executor.tasks
	table.stats = nil // the fake executor does not update catalog objects
	task.doneCB.OnExecDone(nil)
	require.Zero(t, rc.reserved.Load())

	// Merge completion and changed background options cannot bypass cooldown.
	due := supp.todo.readyAt
	sched.handleReservationReleased()
	require.Equal(t, due, supp.todo.readyAt)
	changed := *opts
	changed.CheckBigOnly = !changed.CheckBigOnly
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(&changed))
	require.Equal(t, cooldown, supp.triggers[0].vacuumAfter)
	require.Equal(t, due, supp.todo.readyAt)
	for clock.Now().Before(cooldown) {
		sched.handleReservationReleased()
		if !supp.todo.readyAt.After(clock.Now()) {
			sched.doSched(generation, supp.todo)
		}
		require.Empty(t, generation.ioChan, "no repeated detailed scan during backoff")
		require.Nil(t, sched.vacuumInFlight.Load())
		clock.Advance(min(10*time.Second, cooldown.Sub(clock.Now())))
	}
	due = supp.todo.readyAt
	sched.schedulePendingVacuum(generation, clock.Now())
	require.Equal(t, due, supp.todo.readyAt, "vacuum retry must not advance the ordinary deadline")
	scan = takeVacuumScan(t, sched, generation)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.False(t, (<-rc.decisions).granted)
	require.True(t, supp.triggers[0].vacuumAfter.After(clock.Now()))
	require.Empty(t, supp.triggers[0].assigns)
}

func TestManualVacuumRetryMayFinishAfterWaitingDeadline(t *testing.T) {
	clock := newFakeClock()
	table := promotionTable(9955)
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		decisions:         make(chan reservationProbeDecision, 2),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]
	opts := NewVacuumOpts().WithHollowTopK(2)
	opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: []*objectio.ObjectStats{
		newTestObjectStats(t, 3, 4, 100*mpool.MB, 8192, 1, nil, 0),
	}}}}
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(opts).WithByUser(true))
	sched.doSched(generation, supp.todo)
	scan := takeVacuumScan(t, sched, generation)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.False(t, (<-rc.decisions).granted)
	retry := supp.triggers[0]
	require.False(t, retry.retryUntil.IsZero())

	rc.budget = 6 * mpool.GB
	clock.Advance(retry.vacuumAfter.Sub(clock.Now()))
	sched.doSched(generation, supp.todo)
	scan = takeVacuumScan(t, sched, generation)
	require.Same(t, retry, scan.trigger)
	// The scan started within the waiting window, but reading a large table
	// can itself take longer than that window.
	clock.Advance(2 * time.Minute)
	sched.pruneExpiredManualRetries(clock.Now())
	require.NoError(t, scan.ctx.Err())
	require.Contains(t, supp.triggers, retry)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.True(t, (<-rc.decisions).granted)
	require.Len(t, executor.tasks, 1)
	(<-executor.tasks).doneCB.OnExecDone(nil)
	require.Empty(t, supp.triggers)
	require.Zero(t, rc.reserved.Load())
}

func TestVacuumResultDoesNotHideOrdinaryTrigger(t *testing.T) {
	for _, reason := range []string{"empty-trigger", "short-policy-patch"} {
		t.Run(reason, func(t *testing.T) {
			clock := newFakeClock()
			table := &reservationProbeTable{MergeTable: promotionTable(9956), stats: []*objectio.ObjectStats{
				newTestObjectStats(t, 1, 2, mpool.MB, 1000, 0, nil, 0),
				newTestObjectStats(t, 2, 3, mpool.MB, 1000, 0, nil, 0),
			}}
			executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
			sched := NewMergeScheduler(time.Second,
				&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
			sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
			generation := newMergeSchedulerGeneration()
			supp := sched.supps[table.ID()]
			supp.nextDue = time.Hour
			l0 := NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Minute, [4]float64{})
			if reason == "empty-trigger" {
				supp.baseTrigger = NewMMsgTaskTrigger(table).WithL0(l0)
			}
			sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts()))
			sched.doSched(generation, supp.todo)
			scan := takeVacuumScan(t, sched, generation)
			if reason == "empty-trigger" {
				sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithByUser(true))
			} else {
				sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithExpire(clock.Now().Add(10 * time.Second)).WithL0(l0))
			}
			sched.doSched(generation, supp.todo)
			require.Empty(t, executor.tasks, "same table cannot merge during its scan")
			sched.ioVacuumCheck(scan)
			sched.handleVacuumResult(generation, <-scan.result)
			require.False(t, supp.todo.readyAt.After(clock.Now()), "do not overwrite a normal scheduling request with idle backoff")
			sched.doSched(generation, supp.todo)
			require.Len(t, executor.tasks, 1)
			task := <-executor.tasks
			require.Len(t, task.objs, 2)
			task.doneCB.OnExecDone(nil)
		})
	}
}

func TestOrdinaryVacuumFallbackSurvivesUnrelatedPatch(t *testing.T) {
	clock := newFakeClock()
	table := promotionTable(9957)
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
	rc := newTestRscController(0)
	sched.PatchTestRscController(rc)
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]

	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts))
	expires := clock.Now().Add(2 * time.Second)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithExpire(expires).WithL0(NewLayerZeroOpts()))
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts))
	require.Len(t, supp.triggers, 2)
	require.True(t, supp.triggers[1].retryUntil.IsZero(), "ordinary fallback must not inherit an unrelated patch deadline")
	sched.doSched(generation, supp.todo)
	require.Empty(t, generation.ioChan)

	clock.Advance(3 * time.Second)
	sched.pruneExpiredManualRetries(clock.Now())
	require.Len(t, supp.triggers, 2)
	rc.limit.Store(6 * mpool.GB)
	sched.doSched(generation, supp.todo)
	scan := takeVacuumScan(t, sched, generation)
	require.Equal(t, *DefaultVacuumOpts, scan.opts)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	sched.doSched(generation, supp.todo)
	require.Empty(t, supp.triggers)
}

func TestOrdinaryVacuumFallbackOutlivesExplicitPatch(t *testing.T) {
	for _, order := range []string{"ordinary-first", "patch-first", "fallback-during-scan"} {
		t.Run(order, func(t *testing.T) {
			clock := newFakeClock()
			table := promotionTable(9958)
			sched := NewMergeScheduler(time.Second,
				&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
			sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
			generation := newMergeSchedulerGeneration()
			supp := sched.supps[table.ID()]
			fallback := func() {
				sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts))
			}

			if order == "ordinary-first" {
				fallback()
			}
			expires := clock.Now().Add(2 * time.Second)
			opts := NewVacuumOpts().WithCheckBigOnly(false).WithStartScore(25)
			sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithExpire(expires).WithVacuumCheck(opts))
			if order == "patch-first" {
				fallback()
			}
			sched.doSched(generation, supp.todo)
			scan := takeVacuumScan(t, sched, generation)
			require.Equal(t, *opts, scan.opts)
			require.Equal(t, expires, scan.trigger.retryUntil)
			if order == "fallback-during-scan" {
				fallback()
				require.NoError(t, scan.ctx.Err())
			}
			fallback() // repeated background notifications are still coalesced
			require.Len(t, supp.triggers, 3, "policy, explicit scan, and one ordinary intent")
			ordinary := supp.triggers[1]
			require.True(t, ordinary.retryUntil.IsZero())
			require.NotSame(t, ordinary, scan.trigger)

			clock.Advance(3 * time.Second)
			sched.pruneExpiredManualRetries(clock.Now())
			require.ErrorIs(t, scan.ctx.Err(), context.Canceled)
			require.Len(t, supp.triggers, 2)
			require.Contains(t, supp.triggers, ordinary)
			sched.ioVacuumCheck(scan)
			sched.handleVacuumResult(generation, <-scan.result)
			sched.doSched(generation, supp.todo)
			resumed := takeVacuumScan(t, sched, generation)
			require.Same(t, ordinary, resumed.trigger)
			require.Equal(t, *DefaultVacuumOpts, resumed.opts)
			require.True(t, resumed.trigger.retryUntil.IsZero())
			sched.ioVacuumCheck(resumed)
			sched.handleVacuumResult(generation, <-resumed.result)
			sched.doSched(generation, supp.todo)
			require.Empty(t, supp.triggers)
		})
	}
}

func TestVacuumWaitPreservesOrdinaryDeadline(t *testing.T) {
	clock := newFakeClock()
	first, table, idle := promotionTable(9961), promotionTable(9962), promotionTable(9963)
	sched := NewMergeScheduler(time.Hour,
		&dummyCatalogSource{initTables: []catalog.MergeTable{first, table, idle}}, &dummyExecutor{}, clock)
	sched.PatchTestRscController(newTestRscController(6 * mpool.GB))
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]
	ordinaryDue := supp.todo.readyAt

	sched.handleTaskTrigger(NewMMsgTaskTrigger(first).WithVacuumCheck(NewVacuumOpts()))
	sched.schedulePendingVacuum(generation, clock.Now())
	busy := takeVacuumScan(t, sched, generation)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts()))
	require.Len(t, sched.pendingOneShots, 2)
	require.NotContains(t, sched.pendingOneShots, sched.supps[idle.ID()])

	// A long scan and unrelated completion events do not pull the waiting
	// table into ordinary gathering before its original hour-long deadline.
	for range 12 {
		clock.Advance(5 * time.Second)
		sched.handleReservationReleased()
		sched.schedulePendingVacuum(generation, clock.Now())
		require.Equal(t, ordinaryDue, supp.todo.readyAt)
		require.Empty(t, generation.ioChan)
	}
	sched.ioVacuumCheck(busy)
	sched.handleVacuumResult(generation, <-busy.result)
	sched.schedulePendingVacuum(generation, clock.Now())
	scan := takeVacuumScan(t, sched, generation)
	require.Equal(t, table.ID(), scan.table.ID())
	require.Equal(t, ordinaryDue, supp.todo.readyAt)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.Equal(t, ordinaryDue, supp.todo.readyAt)
	require.Empty(t, sched.pendingOneShots)

	// Only a vacuum cooldown sets the loop's next scan time.
	request := NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts())
	request.vacuumAfter = clock.Now().Add(time.Minute)
	sched.handleTaskTrigger(request)
	require.Equal(t, request.vacuumAfter, sched.schedulePendingVacuum(generation, clock.Now()))
	require.Equal(t, ordinaryDue, supp.todo.readyAt)
	require.Empty(t, generation.ioChan)
	clock.Advance(time.Minute)
	sched.schedulePendingVacuum(generation, clock.Now())
	scan = takeVacuumScan(t, sched, generation)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.Equal(t, ordinaryDue, supp.todo.readyAt)
	require.Empty(t, sched.pendingOneShots)
}

func TestVacuumDenialPreservesOrdinaryBackoff(t *testing.T) {
	for _, name := range []string{"control", "vacuum-denied"} {
		t.Run(name, func(t *testing.T) {
			clock := newFakeClock()
			table := &reservationProbeTable{MergeTable: promotionTable(9964)}
			rc := &manualMergeAdmissionProbe{
				testRscController: newTestRscController(600 * mpool.MB),
				budget:            400 * mpool.MB, decisions: make(chan reservationProbeDecision, 2),
			}
			executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
			base := 5 * time.Second
			sched := NewMergeScheduler(base, &dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
			sched.PatchTestRscController(rc)
			generation := newMergeSchedulerGeneration()
			supp := sched.supps[table.ID()]
			supp.baseTrigger = NewMMsgTaskTrigger(table).
				WithL0(NewLayerZeroOpts().WithToleranceDegressionCurve(1, 1, time.Minute, [4]float64{}))
			due := supp.todo.readyAt
			if name == "vacuum-denied" {
				opts := NewVacuumOpts().WithHollowTopK(2)
				opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: []*objectio.ObjectStats{
					newTestObjectStats(t, 3, 4, 200*mpool.MB, 8192, 1, nil, 0),
				}}}}
				sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(opts))
				sched.schedulePendingVacuum(generation, clock.Now())
				scan := takeVacuumScan(t, sched, generation)
				sched.ioVacuumCheck(scan)
				sched.handleVacuumResult(generation, <-scan.result)
				require.Len(t, rc.decisions, 1)
				require.False(t, (<-rc.decisions).granted)
				require.Len(t, supp.triggers, 1)
				require.Equal(t, clock.Now().Add(vacuumDenialBackoff), supp.triggers[0].vacuumAfter)
			}
			require.Equal(t, base, supp.nextDue)
			require.Equal(t, due, supp.todo.readyAt)

			// An empty ordinary check must back off from 5s to 10s in both
			// cases, not from the Vacuum cooldown to two minutes.
			clock.Advance(due.Sub(clock.Now()))
			sched.doSched(generation, supp.todo)
			require.Empty(t, executor.tasks)
			require.Equal(t, 2*base, supp.nextDue)
			require.Equal(t, clock.Now().Add(2*base), supp.todo.readyAt)

			// Fewer than six object notifications do not accelerate the
			// ordinary deadline. New merge work must still run at 10s.
			table.stats = []*objectio.ObjectStats{
				newTestObjectStats(t, 1, 2, mpool.MB, 1000, 0, nil, 0),
				newTestObjectStats(t, 2, 3, mpool.MB, 1000, 0, nil, 0),
			}
			sched.handleObjectOpsN(table, 2)
			require.Equal(t, clock.Now().Add(2*base), supp.todo.readyAt)
			clock.Advance(2 * base)
			sched.doSched(generation, supp.todo)
			require.Len(t, rc.decisions, 1)
			require.True(t, (<-rc.decisions).granted)
			require.Len(t, executor.tasks, 1)
			(<-executor.tasks).doneCB.OnExecDone(nil)
			require.Empty(t, generation.ioChan)
		})
	}
}

func TestAutoVacuumWaitsForManualMergeRetry(t *testing.T) {
	clock := newFakeClock()
	table, other := promotionTable(9965), promotionTable(9966)
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		decisions:         make(chan reservationProbeDecision, 2),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(5*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table, other}}, executor, clock)
	sched.PatchTestRscController(rc)
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]

	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts()))
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithByUser(true).WithAssignedTasks([]mergeTask{{
		objs: []*objectio.ObjectStats{newTestObjectStats(t, 1, 2, 30*mpool.MB, 1000, 1, nil, 0)},
	}}))

	// The manual task is denied but has a live retry window. Neither the
	// remainder of this scheduling pass nor the independent scan selector
	// may launch a same-table automatic Vacuum.
	sched.doSched(generation, supp.todo)
	require.NotEmpty(t, rc.decisions)
	for len(rc.decisions) > 0 {
		require.False(t, (<-rc.decisions).granted)
	}
	require.True(t, supp.hasManualOneShot())
	require.Empty(t, generation.ioChan)
	sched.schedulePendingVacuum(generation, clock.Now())
	require.Empty(t, generation.ioChan)
	require.Nil(t, sched.vacuumInFlight.Load())

	// A pending manual merge blocks only this table's automatic scan.
	sched.handleTaskTrigger(NewMMsgTaskTrigger(other).WithVacuumCheck(NewVacuumOpts()))
	sched.schedulePendingVacuum(generation, clock.Now())
	busy := takeVacuumScan(t, sched, generation)
	require.Equal(t, other.ID(), busy.table.ID())

	clock.Advance(10 * time.Second)
	rc.budget = 6 * mpool.GB
	sched.handleReservationReleased()
	sched.doSched(generation, supp.todo)
	require.Len(t, rc.decisions, 1)
	require.True(t, (<-rc.decisions).granted)
	require.Len(t, executor.tasks, 1)
	task := <-executor.tasks
	require.False(t, supp.hasManualOneShot())
	sched.ioVacuumCheck(busy)
	sched.handleVacuumResult(generation, <-busy.result)
	sched.schedulePendingVacuum(generation, clock.Now())
	require.Empty(t, generation.ioChan, "wait for the admitted manual merge to finish")

	task.doneCB.OnExecDone(nil)
	sched.schedulePendingVacuum(generation, clock.Now())
	scan := takeVacuumScan(t, sched, generation)
	require.Equal(t, table.ID(), scan.table.ID())
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.Empty(t, supp.triggers)
}

func TestAutoVacuumWaitsForManualVacuumRetry(t *testing.T) {
	clock := newFakeClock()
	table, other := promotionTable(9967), promotionTable(9968)
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		decisions:         make(chan reservationProbeDecision, 2),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(5*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table, other}}, executor, clock)
	sched.PatchTestRscController(rc)
	generation := newMergeSchedulerGeneration()
	supp := sched.supps[table.ID()]

	auto := NewMMsgTaskTrigger(table).WithVacuumCheck(NewVacuumOpts())
	opts := NewVacuumOpts().WithHollowTopK(2)
	opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: []*objectio.ObjectStats{
		newTestObjectStats(t, 3, 4, 100*mpool.MB, 8192, 1, nil, 0),
	}}}}
	manual := NewMMsgTaskTrigger(table).WithVacuumCheck(opts).WithByUser(true)
	sched.handleTaskTrigger(auto)
	sched.handleTaskTrigger(manual)
	sched.schedulePendingVacuum(generation, clock.Now())
	scan := takeVacuumScan(t, sched, generation)
	require.Same(t, manual, scan.trigger)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.Len(t, rc.decisions, 1)
	require.False(t, (<-rc.decisions).granted)
	require.True(t, supp.hasManualOneShot())
	require.True(t, manual.vacuumAfter.After(clock.Now()))
	require.True(t, manual.retryUntil.After(manual.vacuumAfter))

	// The manual scan is cooling down. Both selectors must leave its table's
	// automatic request pending, but the independent selector can scan others.
	sched.doSched(generation, supp.todo)
	require.Empty(t, generation.ioChan)
	require.Equal(t, manual.vacuumAfter, sched.schedulePendingVacuum(generation, clock.Now()))
	require.Empty(t, generation.ioChan)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(other).WithVacuumCheck(NewVacuumOpts()))
	sched.schedulePendingVacuum(generation, clock.Now())
	busy := takeVacuumScan(t, sched, generation)
	require.Equal(t, other.ID(), busy.table.ID())
	sched.ioVacuumCheck(busy)
	sched.handleVacuumResult(generation, <-busy.result)

	rc.budget = 6 * mpool.GB
	clock.Advance(manual.vacuumAfter.Sub(clock.Now()))
	sched.schedulePendingVacuum(generation, clock.Now())
	scan = takeVacuumScan(t, sched, generation)
	require.Same(t, manual, scan.trigger)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.Len(t, rc.decisions, 1)
	require.True(t, (<-rc.decisions).granted)
	require.Len(t, executor.tasks, 1)
	require.Equal(t, []*MMsgTaskTrigger{auto}, supp.triggers)

	task := <-executor.tasks
	task.doneCB.OnExecDone(nil)
	sched.schedulePendingVacuum(generation, clock.Now())
	scan = takeVacuumScan(t, sched, generation)
	require.Same(t, auto, scan.trigger)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(generation, <-scan.result)
	require.Empty(t, supp.triggers)
}

// A slot owner may spend longer in I/O than the entire manual retry window.
// Keep only the manual intent and give it one final scan before new work.
func TestManualVacuumFinalRetryAfterBusySlot(t *testing.T) {
	for _, outcome := range []string{"admitted", "denied", "paused", "memory-pressure"} {
		t.Run(outcome, func(t *testing.T) {
			clock := newFakeClock()
			table, other, queued := promotionTable(9969), promotionTable(9970), promotionTable(9971)
			rc := &manualMergeAdmissionProbe{
				testRscController: newTestRscController(6 * mpool.GB),
				decisions:         make(chan reservationProbeDecision, 2),
			}
			executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
			sched := NewMergeScheduler(5*time.Second,
				&dummyCatalogSource{initTables: []catalog.MergeTable{table, other, queued}}, executor, clock)
			sched.PatchTestRscController(rc)
			generation := newMergeSchedulerGeneration()
			supp := sched.supps[table.ID()]
			opts := NewVacuumOpts().WithHollowTopK(2)
			opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: []*objectio.ObjectStats{
				newTestObjectStats(t, 3, 4, 100*mpool.MB, 8192, 1, nil, 0),
			}}}}
			manual := NewMMsgTaskTrigger(table).WithVacuumCheck(opts).WithByUser(true)
			sched.handleTaskTrigger(manual)
			sched.schedulePendingVacuum(generation, clock.Now())
			scan := takeVacuumScan(t, sched, generation)
			sched.ioVacuumCheck(scan)
			sched.handleVacuumResult(generation, <-scan.result)
			require.False(t, (<-rc.decisions).granted)
			deadline := manual.retryUntil
			require.True(t, deadline.After(manual.vacuumAfter))

			// During the cooldown, unrelated scans are still allowed. Hold
			// the first one's slot and queue another older background intent.
			sched.handleTaskTrigger(NewMMsgTaskTrigger(other).WithVacuumCheck(NewVacuumOpts()))
			sched.schedulePendingVacuum(generation, clock.Now())
			busy := takeVacuumScan(t, sched, generation)
			require.Equal(t, other.ID(), busy.table.ID())
			background := NewMMsgTaskTrigger(queued).WithVacuumCheck(NewVacuumOpts())
			sched.handleTaskTrigger(background)
			require.True(t, background.vacuumAfter.Before(manual.vacuumAfter))

			clock.Advance(deadline.Sub(clock.Now()) + time.Second)
			switch outcome {
			case "admitted":
				rc.budget = 6 * mpool.GB
			case "paused":
				sched.handleSwitch(MMsgSwitch{On: false})
			case "memory-pressure":
				rc.limit.Store(0)
			}
			sched.pruneExpiredManualRetries(clock.Now())
			blocked := outcome == "paused" || outcome == "memory-pressure"
			if blocked {
				require.Empty(t, supp.triggers, "other admission gates still enforce expiry")
			} else {
				require.Equal(t, []*MMsgTaskTrigger{manual}, supp.triggers)
				require.Equal(t, deadline, manual.retryUntil, "the retry window must not renew")
				require.Empty(t, manual.assigns)
			}
			if blocked {
				sched.handleSwitch(MMsgSwitch{On: true})
				rc.limit.Store(6 * mpool.GB)
			}
			sched.ioVacuumCheck(busy)
			sched.handleVacuumResult(generation, <-busy.result)

			if !blocked {
				// Neither entry path may let a background scan take the
				// newly freed slot ahead of the overdue manual request.
				if outcome == "admitted" {
					sched.schedulePendingVacuum(generation, clock.Now())
				} else {
					sched.doSched(generation, sched.supps[queued.ID()].todo)
				}
				scan = takeVacuumScan(t, sched, generation)
				require.Same(t, manual, scan.trigger)
				sched.ioVacuumCheck(scan)
				sched.handleVacuumResult(generation, <-scan.result)
				require.Equal(t, outcome == "admitted", (<-rc.decisions).granted)
				if outcome == "admitted" {
					require.Len(t, executor.tasks, 1)
					(<-executor.tasks).doneCB.OnExecDone(nil)
				}
				require.Empty(t, supp.triggers, "the final attempt cannot enqueue another manual retry")
			}
			sched.schedulePendingVacuum(generation, clock.Now())
			scan = takeVacuumScan(t, sched, generation)
			require.Same(t, background, scan.trigger)
			sched.ioVacuumCheck(scan)
			sched.handleVacuumResult(generation, <-scan.result)
			require.Empty(t, sched.pendingOneShots)
		})
	}
}

func TestLaunchPadCanMerge(t *testing.T) {
	pad := newLaunchPad(newFakeClock())
	stats := newTestObjectStats(t, 1, 2, 1, 1, 0, nil, 0)
	require.False(t, pad.canMerge())
	pad.leveledObjects[0] = append(pad.leveledObjects[0], stats)
	require.False(t, pad.canMerge())
	pad.tombstoneStats = append(pad.tombstoneStats, stats)
	require.True(t, pad.canMerge())
	pad.Reset()
	require.False(t, pad.canMerge())
	pad.leveledObjects[1] = append(pad.leveledObjects[1], stats, stats)
	require.True(t, pad.canMerge())
}

// Tables can be unloaded only after the scheduler checked them, so it must check
// them also when there is no memory for merges.
func TestLowMemoryDoesNotStopChecks(t *testing.T) {
	clock := newFakeClock()
	tables := make([]catalog.MergeTable, 300)
	entries := make([]*catalog.TableEntry, len(tables))
	for i := range tables {
		table := promotionTable(uint64(9100 + i))
		tables[i], entries[i] = table, table.(catalog.TNMergeTable).TableEntry
	}
	sched := NewMergeScheduler(time.Minute, &dummyCatalogSource{initTables: tables}, &dummyExecutor{}, clock)
	sched.PatchTestRscController(newTestRscController(0))
	sched.Start()
	t.Cleanup(sched.Stop)
	for _, table := range tables {
		sched.OnTableNeedsCheck(table)
	}
	require.Eventually(t, func() bool {
		return !slices.ContainsFunc(entries, func(entry *catalog.TableEntry) bool { return !entry.MergeIdle() })
	}, 5*time.Second, time.Millisecond)
}

type tombstoneItem struct{ *catalog.ObjectEntry }

func (tombstoneItem) ForeachRowid(context.Context, any, func(types.Rowid, bool, int) error) error {
	return nil
}

func (tombstoneItem) MakeBufferBatch() (any, func()) { return nil, func() {} }

// openingTable opens other tables when the scheduler checks where it comes from,
// as an index table does with its parent.
type openingTable struct {
	catalog.TNMergeTable
	open func()
}

func (t *openingTable) IsFromPublication() bool {
	t.open()
	return true
}

func (t *openingTable) IterTombstoneItem() iter.Seq[catalog.MergeTombstoneItem] {
	return func(yield func(catalog.MergeTombstoneItem) bool) {
		yield(tombstoneItem{catalog.MockObjEntryWithTbl(t.TableEntry, 1, true)})
	}
}

// The main loop must not wait for itself when it opens a table, and commits must
// not wait for the main loop.
func TestRegisterTablesDuringCheck(t *testing.T) {
	sched := NewMergeScheduler(time.Hour, &dummyCatalogSource{}, &dummyExecutor{}, NewStdClock())
	const count = 10000 // more than messages fit into the queue
	tables := make([]catalog.MergeTable, count)
	for i := range tables {
		tables[i] = promotionTable(uint64(20000 + i))
	}
	opened := make(chan struct{})
	table := &openingTable{
		TNMergeTable: promotionTable(9999).(catalog.TNMergeTable),
		open: sync.OnceFunc(func() {
			for _, table := range tables {
				sched.OnCreateTableCommit(table)
			}
			close(opened)
		}),
	}
	sched.OnCreateTableCommit(table)
	sched.OnTableNeedsCheck(table)
	sched.Start()
	select {
	case <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the scheduler waits for itself")
	}
	t.Cleanup(sched.Stop)
	require.False(t, requireQuery(t, sched, tables[count-1]).NotExists)

	// A table that is unloaded before it was registered stays forgotten.
	sched.Stop()
	require.Len(t, sched.supps, count+1)
	sched.pendingUnloads = map[uint64]catalog.MergeTable{table.ID(): table}
	sched.drainCatalogRequests()
	require.Len(t, sched.supps, count)
}

type tableWithObjects struct {
	catalog.TNMergeTable
	objects []catalog.MergeDataItem
}

func (t tableWithObjects) IterDataItem() iter.Seq[catalog.MergeDataItem] {
	return slices.Values(t.objects)
}

// A flush writes large objects with level 0. Merges must take them too.
func TestLargeFlushedObjectsAreMerged(t *testing.T) {
	const large = options.DefaultMinOsizeQualifiedBytes + 1
	table := tableWithObjects{TNMergeTable: promotionTable(9998).(catalog.TNMergeTable)}
	for i := range int32(4) {
		table.objects = append(table.objects, newSortedTestObjectEntry(t, i, 100+i, large))
	}
	table.objects = append(table.objects, newSortedTestObjectEntry(t, 1, 100, 1))

	pad := newLaunchPad(NewStdClock())
	pad.InitWithTrigger(NewMMsgTaskTrigger(table).WithL0(NewLayerZeroOpts()).WithLn(1, MAX_LV, NewOverlapOptions()), time.Time{})
	require.Len(t, pad.leveledObjects[0], 1)
	require.Len(t, pad.leveledObjects[1], 4)
	tasks, err := GatherOverlapMergeTasks(t.Context(), pad.leveledObjects[1], NewOverlapOptions(), 1)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].objs, 4)
}
