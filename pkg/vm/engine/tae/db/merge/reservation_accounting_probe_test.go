// Copyright 2026 Matrix Origin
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
	"context"
	"fmt"
	"iter"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This deterministic controller implements the production default Acquire
// contract: a refusal leaves reservations unchanged. No host pressure or large
// allocations are needed to exercise scheduler admission.
type reservationProbeDecision struct {
	ask     int64
	granted bool
}

type observedRetryClock struct {
	*fakeClock
	resets chan retryTimerReset
}

func (c *observedRetryClock) NewTimer(d time.Duration) clockwork.Timer {
	return &observedRetryTimer{Timer: c.fakeClock.NewTimer(d), clock: c.fakeClock, resets: c.resets}
}

type retryTimerReset struct {
	at    time.Time
	delay time.Duration
}

type observedRetryTimer struct {
	clockwork.Timer
	clock  *fakeClock
	resets chan<- retryTimerReset
}

func (t *observedRetryTimer) Reset(d time.Duration) bool {
	ok := t.Timer.Reset(d)
	select {
	case t.resets <- retryTimerReset{at: t.clock.Now(), delay: d}:
	default:
	}
	return ok
}

type reservationProbeRSC struct {
	limit     int64
	held      int64
	decisions []reservationProbeDecision
	releases  []int64
}

func (*reservationProbeRSC) Refresh()    {}
func (*reservationProbeRSC) PrintUsage() {}
func (r *reservationProbeRSC) Available() int64 {
	return max(int64(0), r.limit-r.held)
}
func (r *reservationProbeRSC) Acquire(ask int64) (int64, bool) {
	granted := ask <= r.Available()
	r.decisions = append(r.decisions, reservationProbeDecision{ask, granted})
	if granted {
		r.held += ask
	}
	return r.Available(), granted
}
func (r *reservationProbeRSC) Release(size int64) int64 {
	r.releases = append(r.releases, size)
	r.held = max(int64(0), r.held-size)
	return r.Available()
}

// A tiny MergeTable implementation delegates all identity/lifecycle behavior to
// the existing catalog fixture and supplies valid visible object metadata.
type reservationProbeTable struct {
	catalog.MergeTable
	stats []*objectio.ObjectStats
}

type reservationProbeItem struct{ stats *objectio.ObjectStats }

func (i reservationProbeItem) GetCreatedAt() types.TS                { return types.BuildTS(1, 0) }
func (i reservationProbeItem) GetObjectStats() *objectio.ObjectStats { return i.stats }
func (p *reservationProbeTable) IterDataItem() iter.Seq[catalog.MergeDataItem] {
	return func(yield func(catalog.MergeDataItem) bool) {
		for _, stat := range p.stats {
			if !yield(reservationProbeItem{stat}) {
				return
			}
		}
	}
}

type reservationProbeExecutor struct {
	delayed  *delayedCompletionExecutor
	rejectAt int
	attempts int
}

func (e *reservationProbeExecutor) ExecuteFor(table catalog.MergeTable, task mergeTask) bool {
	e.attempts++
	if e.attempts == e.rejectAt {
		return false // normal executor scheduling failure; no completion follows
	}
	return e.delayed.ExecuteFor(table, task)
}

func reservationProbeKey(task mergeTask) string {
	keys := make([]string, 0, len(task.objs))
	for _, obj := range task.objs {
		keys = append(keys, fmt.Sprintf("%x", obj.ObjectName()))
	}
	sort.Strings(keys)
	return strings.Join(keys, "/")
}

// This ledger owns individual successful grants. Unlike the implementation's
// scalar Release(size), completion can remove only that task's own grant.
type reservationProbeLedger map[string]int64

func (l reservationProbeLedger) total() int64 {
	var total int64
	for _, size := range l {
		total += size
	}
	return total
}

func TestMergeReservationReachableBudgetProbe(t *testing.T) {
	// OriginSize is a scalar in ObjectStats, not a payload allocation. With
	// three 64MiB logical objects per task the estimate exceeds 500MiB,
	// allowing the production handleMainLoop admission guard to pass first.
	runMergeReservationAccountingProbe(t, 64*mpool.MB, true)
}

func runMergeReservationAccountingProbe(t *testing.T, originSize uint32, checkGlobalGuard bool) {
	for _, path := range []string{"assigned_tasks", "two_Ln_clusters"} {
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				ample    bool
				rejectAt int
			}{
				{name: "tight_budget"},
				{name: "sufficient_budget", ample: true},
				{name: "schedule_failure", ample: true, rejectAt: 2},
			} {
				t.Run(tc.name, func(t *testing.T) {
					table := &reservationProbeTable{MergeTable: promotionTable(8901)}
					// Six metadata-only objects: two disjoint key clusters, each
					// containing the minimum default overlap depth of three.
					for cluster := range 2 {
						for range 3 {
							lo := int32(cluster*100 + 1)
							table.stats = append(table.stats,
								newTestObjectStats(t, lo, lo+1, originSize, 2, 1, nil, 0))
						}
					}
					clock := newFakeClock()
					trigger := NewMMsgTaskTrigger(table)
					if path == "assigned_tasks" {
						// Assigned triggers are used by ioVacuumCheck and are an
						// existing package seam. The tasks have disjoint objects.
						trigger.WithAssignedTasks([]mergeTask{
							{objs: table.stats[:3], level: 1, note: "cluster one"},
							{objs: table.stats[3:], level: 1, note: "cluster two"},
						})
					} else {
						trigger.WithLn(1, 1, DefaultOverlapOpts.Clone())
					}
					// Estimate uses metadata only; the size never allocates a
					// corresponding physical object or merge input payload.
					estimate := int64(mergesort.EstimateMergeSizeWithBlockRows(IterStats(table.stats[:3]), table.GetBlockMaxRows()))
					require.Positive(t, estimate)
					if !checkGlobalGuard {
						require.Less(t, estimate, int64(1024))
					}
					budget := estimate * 3 / 2
					if tc.ample {
						budget = estimate * 2
					}
					rc := &reservationProbeRSC{limit: budget}
					if checkGlobalGuard {
						require.GreaterOrEqual(t, rc.Available(), int64(500*mpool.MB),
							"initial budget must pass handleMainLoop's global admission guard")
						if !tc.ample {
							require.Less(t, budget-estimate, int64(500*mpool.MB),
								"the budget falls below the global guard after the first grant inside this doSched")
						}
					}
					gathered := newLaunchPad(clock).gatherByTrigger(
						context.Background(), trigger, clock.Now(), rc)
					require.Len(t, gathered, 2, "both independent tasks fit the same initial budget")
					seen := make(map[string]struct{})
					for _, task := range gathered {
						require.Len(t, task.objs, 3, "gather must not trim this fixture")
						require.Equal(t, estimate, int64(task.eSize))
						require.True(t, resourceAvailable(estimate, rc))
						for _, obj := range task.objs {
							key := fmt.Sprintf("%x", obj.ObjectName())
							_, duplicate := seen[key]
							require.False(t, duplicate, "executor scopes must be disjoint")
							seen[key] = struct{}{}
						}
					}
					require.Len(t, seen, 6)
					require.Zero(t, rc.held, "gather is only an availability check")
					delayed := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
					executor := &reservationProbeExecutor{delayed: delayed, rejectAt: tc.rejectAt}
					sched := NewMergeScheduler(time.Hour,
						&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
					sched.PatchTestRscController(rc)
					// Run the real single-threaded scheduler transition directly.
					// No service, worker goroutine, wall-clock sleep, or fake
					// operator state is involved.
					sched.handleTaskTrigger(trigger)
					supp := sched.supps[table.ID()]
					require.False(t, sched.allPaused)
					require.False(t, supp.paused)
					require.False(t, table.HasDropCommitted())
					require.False(t, supp.todo.readyAt.After(clock.Now()))
					require.Zero(t, supp.mergingTaskCnt.Load())
					require.LessOrEqual(t, len(sched.msgChan), 50)
					sched.doSched(nil, supp.todo)
					accepted := make([]mergeTask, 0, len(delayed.tasks))
					for len(delayed.tasks) > 0 {
						accepted = append(accepted, <-delayed.tasks)
					}
					// Completion is immediate and deterministic, but register
					// cleanup before any assertion that can end the test.
					t.Cleanup(func() {
						for _, task := range accepted {
							task.doneCB.OnExecDone(nil)
						}
					})
					require.Len(t, rc.decisions, 2)
					require.True(t, rc.decisions[0].granted)
					require.Equal(t, estimate, rc.decisions[0].ask)
					require.Equal(t, estimate, rc.decisions[1].ask)
					wantAccepted := 2
					if !tc.ample || tc.rejectAt != 0 {
						wantAccepted = 1
					}
					require.Equal(t, wantAccepted, len(accepted))
					wantAttempts := wantAccepted
					if tc.rejectAt != 0 {
						wantAttempts++
					}
					require.Equal(t, wantAttempts, executor.attempts)
					require.Equal(t, tc.ample, rc.decisions[1].granted)
					if tc.rejectAt != 0 {
						require.Equal(t, []int64{estimate}, rc.releases)
					} else {
						require.Empty(t, rc.releases)
					}
					ledger := make(reservationProbeLedger)
					for _, task := range accepted {
						ledger[reservationProbeKey(task)] = int64(task.eSize)
					}
					require.Equal(t, ledger.total(), rc.held)
					require.Equal(t, int64(len(accepted)), supp.mergingTaskCnt.Load())

					// Finish the second accepted task first. If its Acquire was
					// denied, it owns no grant and cannot release the first's.
					for i := len(accepted) - 1; i >= 0; i-- {
						task := accepted[i]
						before := rc.held
						delete(ledger, reservationProbeKey(task))
						task.doneCB.OnExecDone(nil)
						t.Logf("completed_accepted_task=%d held_before=%d held_after=%d independent_ledger=%d pending=%d",
							i+1, before, rc.held, ledger.total(), supp.mergingTaskCnt.Load())
						assert.Equal(t, ledger.total(), rc.held,
							"completion must release only the completing task's successful grant")
					}
					require.Zero(t, supp.mergingTaskCnt.Load())
					require.Zero(t, rc.held)
					require.Empty(t, ledger)
				})
			}
		})
	}
}

func TestMergeReservationContinuesAfterDenial(t *testing.T) {
	table := &reservationProbeTable{MergeTable: promotionTable(8902)}
	for cluster := range 3 {
		size := uint32(64 * mpool.MB)
		if cluster == 2 {
			size /= 4
		}
		for range 3 {
			lo := int32(cluster*100 + 1)
			table.stats = append(table.stats, newTestObjectStats(t, lo, lo+1, size, 2, 1, nil, 0))
		}
	}
	large := int64(mergesort.EstimateMergeSizeWithBlockRows(IterStats(table.stats[:3]), table.GetBlockMaxRows()))
	small := int64(mergesort.EstimateMergeSizeWithBlockRows(IterStats(table.stats[6:]), table.GetBlockMaxRows()))
	require.Less(t, small, large/2)
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: large * 3 / 2}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 3)}
	sched := NewMergeScheduler(5*time.Second, &dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	trigger := NewMMsgTaskTrigger(table).WithByUser(true).WithAssignedTasks([]mergeTask{
		{objs: table.stats[:3]}, {objs: table.stats[3:6]}, {objs: table.stats[6:]},
	})
	sched.handleTaskTrigger(trigger)
	supp := sched.supps[table.ID()]
	denied := testutil.ToFloat64(v2.TaskMergeDeniedCounter)
	sched.doSched(nil, supp.todo)
	require.Equal(t, denied+1, testutil.ToFloat64(v2.TaskMergeDeniedCounter), "one of three merges was denied")
	require.Len(t, executor.tasks, 2)
	first, second := <-executor.tasks, <-executor.tasks
	t.Cleanup(func() {
		first.doneCB.OnExecDone(nil)
		second.doneCB.OnExecDone(nil)
	})
	require.Len(t, rc.decisions, 3)
	require.True(t, rc.decisions[0].granted)
	require.False(t, rc.decisions[1].granted)
	require.True(t, rc.decisions[2].granted)
	require.Equal(t, large+small, rc.held)
	second.doneCB.OnExecDone(nil)
	second.doneCB.OnExecDone(nil)
	require.Equal(t, large, rc.held)
	require.Equal(t, []int64{small}, rc.releases)
	require.Equal(t, int64(1), supp.mergingTaskCnt.Load())
	first.doneCB.OnExecDone(nil)
	require.Zero(t, rc.held)
	require.Equal(t, []int64{small, large}, rc.releases)

	clock.Advance(5 * time.Second)
	sched.doSched(nil, supp.todo)
	require.Len(t, executor.tasks, 1, "already submitted candidates must not run again")
	require.Equal(t, denied+1, testutil.ToFloat64(v2.TaskMergeDeniedCounter), "the retry had memory")
	retried := <-executor.tasks
	t.Cleanup(func() { retried.doneCB.OnExecDone(nil) })
	require.Equal(t, table.stats[3:6], retried.objs)
	require.Equal(t, large, rc.held)
	retried.doneCB.OnExecDone(nil)
	require.Zero(t, rc.held)
	require.Empty(t, supp.triggers)
}

type inlineCompletionExecutor struct {
	tasks           []mergeTask
	rc              *reservationProbeRSC
	attempts        int
	heldAtEntry     []int64
	releasesAtEntry [][]int64
}

func (e *inlineCompletionExecutor) ExecuteFor(_ catalog.MergeTable, task mergeTask) bool {
	e.attempts++
	e.heldAtEntry = append(e.heldAtEntry, e.rc.held)
	e.releasesAtEntry = append(e.releasesAtEntry, append([]int64(nil), e.rc.releases...))
	if e.attempts == 2 {
		return false
	}
	e.tasks = append(e.tasks, task)
	if e.attempts == 3 {
		task.doneCB.OnExecDone(nil)
	}
	return true
}

func TestMergeReservationInlineCompletion(t *testing.T) {
	const blockRows = uint32(16384)
	table := &reservationProbeTable{MergeTable: mergeTableWithBlockRows(8903, blockRows)}
	for cluster := range 3 {
		for range 3 {
			lo := int32(cluster*100 + 1)
			table.stats = append(table.stats, newTestObjectStats(t, lo, lo+1, 64*mpool.MB, blockRows, 1, nil, 0))
		}
	}
	size := int64(mergesort.EstimateMergeSizeWithBlockRows(IterStats(table.stats[:3]), table.GetBlockMaxRows()))
	defaultSize := mergesort.EstimateMergeSizeWithBlockRows(IterStats(table.stats[:3]), objectio.BlockMaxRows)
	require.Greater(t, size, int64(defaultSize))
	rc := &reservationProbeRSC{limit: size * 2}
	executor := &inlineCompletionExecutor{rc: rc}
	clock := newFakeClock()
	sched := NewMergeScheduler(time.Hour, &dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	trigger := NewMMsgTaskTrigger(table).WithAssignedTasks([]mergeTask{
		{objs: table.stats[:3]}, {objs: table.stats[3:6]}, {objs: table.stats[6:]},
	})
	sched.handleTaskTrigger(trigger)
	supp := sched.supps[table.ID()]
	sched.doSched(nil, supp.todo)
	t.Cleanup(func() {
		for _, task := range executor.tasks {
			task.doneCB.OnExecDone(nil)
		}
	})
	require.Len(t, executor.tasks, 2)
	require.Equal(t, []int64{size, size * 2, size * 2}, executor.heldAtEntry)
	require.Equal(t, []int64{size}, executor.releasesAtEntry[2])
	require.Equal(t, size, rc.held)
	require.Equal(t, []int64{size, size}, rc.releases)
	require.Equal(t, int64(1), supp.mergingTaskCnt.Load())
	executor.tasks[1].doneCB.OnExecDone(nil)
	require.Equal(t, size, rc.held)
	require.Equal(t, []int64{size, size}, rc.releases)
	executor.tasks[0].doneCB.OnExecDone(nil)
	require.Zero(t, rc.held)
	require.Equal(t, []int64{size, size, size}, rc.releases)
}

// The simulated RSS and reservations let gathering and aggregate admission
// see different available budgets without relying on the test host's memory.
// strictRscController denies what does not fit into its limit.
type strictRscController struct{ *testRscController }

func (r strictRscController) Acquire(ask int64) (int64, bool) {
	if available := r.Available(); ask > available {
		return available, false
	}
	return r.testRscController.Acquire(ask)
}

type manualMergeAdmissionProbe struct {
	*testRscController
	budget    int64
	decisions chan reservationProbeDecision
}

func (r *manualMergeAdmissionProbe) Acquire(ask int64) (int64, bool) {
	available := max(0, r.budget-r.reserved.Load())
	granted := ask <= available
	if granted {
		r.reserved.Add(ask)
		available -= ask
	}
	select {
	case r.decisions <- reservationProbeDecision{ask: ask, granted: granted}:
	default:
	}
	return available, granted
}

func TestManualMergeAfterReservationDenial(t *testing.T) {
	for _, tc := range []struct {
		name    string
		held    int64
		expires bool
	}{
		{name: "budget_available"},
		{name: "retry_after_release", held: 3 * mpool.GB},
		{name: "bounded_retry", held: 3 * mpool.GB, expires: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := promotionTable(8904)
			objs := []*objectio.ObjectStats{
				newTestObjectStats(t, 1, 3, 300*mpool.MB, 2, 1, nil, 0),
				newTestObjectStats(t, 2, 4, 300*mpool.MB, 2, 1, nil, 0),
			}
			const interval = 5 * time.Second
			clock := newFakeClock()
			rc := &manualMergeAdmissionProbe{
				testRscController: newTestRscController(6 * mpool.GB),
				budget:            4 * mpool.GB,
				decisions:         make(chan reservationProbeDecision, 4),
			}
			rc.reserved.Store(tc.held)
			estimate := int64(mergesort.EstimateMergeSizeWithBlockRows(
				IterStats(objs), table.GetBlockMaxRows()))
			require.True(t, resourceAvailable(estimate, rc), "both objects must pass gathering")
			if tc.held != 0 {
				require.Greater(t, estimate, rc.budget-tc.held, "final admission must deny the full task")
			}

			executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
			sched := NewMergeScheduler(interval, &dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
			sched.PatchTestRscController(rc)
			sched.Start()
			t.Cleanup(sched.Stop)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			query := func() *QueryAnswer {
				answer, err := sched.Query(ctx, table)
				require.NoError(t, err)
				return answer
			}
			sched.PauseTable(table)
			require.False(t, query().AutoMergeOn)
			require.NoError(t, sched.SendTrigger(NewMMsgTaskTrigger(table).WithByUser(true).
				WithAssignedTasks(NewMergeTaskFromSpecObjects(objs, 1))))

			select {
			case decision := <-rc.decisions:
				require.Equal(t, reservationProbeDecision{ask: estimate, granted: tc.held == 0}, decision)
			case <-ctx.Done():
				t.Fatal("manual merge did not reach admission")
			}
			if tc.held != 0 {
				require.Zero(t, query().DataMergeCnt)
				require.Empty(t, executor.tasks)
				require.Equal(t, tc.held, rc.reserved.Load())
				if tc.expires {
					require.NotEmpty(t, query().Triggers, "denied manual work should remain visible")
					clock.Advance(2 * time.Minute)
					require.Eventually(t, func() bool {
						answer, err := sched.Query(ctx, table)
						return err == nil && answer.Triggers == ""
					}, time.Second, time.Millisecond)
					require.Empty(t, rc.decisions, "expired work must not attempt admission again")
					require.Empty(t, executor.tasks)
					require.Equal(t, tc.held, rc.reserved.Load())
					return
				}
				rc.Release(tc.held)
				clock.Advance(interval)
				query()
			}

			select {
			case task := <-executor.tasks:
				require.Equal(t, objs, task.objs)
				require.Equal(t, estimate, rc.reserved.Load())
				task.doneCB.OnExecDone(nil)
			case <-ctx.Done():
				t.Fatal("queued manual merge was lost after reservation capacity returned")
			}
			clock.Advance(interval)
			answer := query()
			require.EqualValues(t, 1, answer.DataMergeCnt)
			require.Zero(t, answer.PendingMergeCnt)
			require.Empty(t, answer.Triggers)
			require.Empty(t, executor.tasks)
			require.Zero(t, rc.reserved.Load())
		})
	}
}

func TestManualMergeRetryWakesWhenBusyTaskCompletes(t *testing.T) {
	for _, phase := range []string{"running", "restart", "stopped"} {
		t.Run(phase, func(t *testing.T) {
			runManualMergeRetryCompletion(t, phase)
		})
	}
}

func runManualMergeRetryCompletion(t *testing.T, completionPhase string) {
	table := promotionTable(8905)
	firstObjs := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 300*mpool.MB, 2, 1, nil, 0),
		newTestObjectStats(t, 2, 3, 300*mpool.MB, 2, 1, nil, 0),
	}
	secondObjs := []*objectio.ObjectStats{
		newTestObjectStats(t, 3, 4, 300*mpool.MB, 2, 1, nil, 0),
		newTestObjectStats(t, 4, 5, 300*mpool.MB, 2, 1, nil, 0),
	}
	estimate := int64(mergesort.EstimateMergeSizeWithBlockRows(
		IterStats(firstObjs), table.GetBlockMaxRows()))
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		budget:            estimate,
		decisions:         make(chan reservationProbeDecision, 4),
	}
	clock := newFakeClock()
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
	sched := NewMergeScheduler(100*time.Second, &dummyCatalogSource{
		initTables: []catalog.MergeTable{table},
	}, executor, clock)
	sched.PatchTestRscController(rc)
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	query := func() *QueryAnswer {
		answer, err := sched.Query(ctx, table)
		require.NoError(t, err)
		return answer
	}
	sched.PauseTable(table)
	require.False(t, query().AutoMergeOn)
	tasks := append(NewMergeTaskFromSpecObjects(firstObjs, 1),
		NewMergeTaskFromSpecObjects(secondObjs, 1)...)
	require.NoError(t, sched.SendTrigger(NewMMsgTaskTrigger(table).
		WithByUser(true).WithAssignedTasks(tasks)))
	for _, granted := range []bool{true, false} {
		select {
		case decision := <-rc.decisions:
			require.Equal(t, reservationProbeDecision{ask: estimate, granted: granted}, decision)
		case <-ctx.Done():
			t.Fatal("initial manual merge did not reach both admissions")
		}
	}
	first := <-executor.tasks
	t.Cleanup(func() { first.doneCB.OnExecDone(nil) })
	require.Equal(t, firstObjs, first.objs)
	require.NotEmpty(t, query().Triggers)

	// The first retry fires while the table is busy. Keep the next check
	// inside the manual retry window even if the completion wake is lost.
	clock.Advance(15 * time.Second)
	require.Eventually(t, func() bool {
		due := query().NextCheckDue
		return due > 0 && due <= 15*time.Second
	}, time.Second, time.Millisecond)
	switch completionPhase {
	case "running":
		clock.Advance(time.Second)
		first.doneCB.OnExecDone(nil)
	case "restart":
		oldGeneration := sched.generation.Load()
		sched.Stop()
		sched.Start()
		require.NotSame(t, oldGeneration, sched.generation.Load())
		query() // wait until the new loop has rearmed retained retries
		clock.Advance(time.Second)
		first.doneCB.OnExecDone(nil)
	case "stopped":
		sched.Stop()
		first.doneCB.OnExecDone(nil)
		sched.Start()
	}
	select {
	case second := <-executor.tasks:
		t.Cleanup(func() { second.doneCB.OnExecDone(nil) })
		require.Equal(t, secondObjs, second.objs)
		second.doneCB.OnExecDone(nil)
	case <-ctx.Done():
		t.Fatal("completion did not wake the denied manual merge")
	}
	answer := query()
	require.EqualValues(t, 2, answer.DataMergeCnt)
	require.Zero(t, answer.PendingMergeCnt)
	require.Empty(t, answer.Triggers)
	require.Zero(t, rc.reserved.Load())
}

func TestManualMergeRetrySurvivesTablePause(t *testing.T) {
	table := promotionTable(8906)
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: 100}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	retry.assigns = []mergeTask{{eSize: 40, note: "manual retry"}}
	background := NewMMsgTaskTrigger(table).WithAssignedTasks([]mergeTask{{eSize: 1}})
	supp.triggers = append(supp.triggers, retry, background)
	sched.pq.Update(supp.todo, clock.Now().Add(5*time.Second))

	sched.handleSwitch(MMsgSwitch{Table: table, On: false})
	require.True(t, supp.paused)
	require.Equal(t, 5*time.Second, supp.todo.readyAt.Sub(clock.Now()))
	clock.Advance(5 * time.Second)
	sched.doSched(nil, supp.todo)
	require.Len(t, executor.tasks, 1)
	task := <-executor.tasks
	t.Cleanup(func() { task.doneCB.OnExecDone(nil) })
	require.Equal(t, "manual retry", task.note)
	require.Equal(t, int64(40), rc.held)
	task.doneCB.OnExecDone(nil)
	require.Zero(t, rc.held)
	require.Empty(t, supp.triggers)

	sched.handleSwitch(MMsgSwitch{Table: table, On: true})
	sched.handleSwitch(MMsgSwitch{Table: table, On: false})
	require.Equal(t, 24*time.Hour, supp.todo.readyAt.Sub(clock.Now()),
		"a paused table without manual work retains the ordinary long delay")
}

func TestManualMergeRetriesAreFairAcrossRequests(t *testing.T) {
	table := promotionTable(8907)
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: 60}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	policy := NewMMsgTaskTrigger(table).WithExpire(clock.Now().Add(2 * time.Minute))
	small := NewMMsgTaskTrigger(table).WithByUser(true)
	small.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	small.assigns = []mergeTask{{eSize: 40, note: "earlier small request"}}
	large := NewMMsgTaskTrigger(table).WithByUser(true)
	large.retryUntil = small.retryUntil
	large.assigns = []mergeTask{{eSize: 80, note: "later large request"}}
	supp.triggers = []*MMsgTaskTrigger{policy, small, large}

	sched.doSched(nil, supp.todo)
	require.Equal(t, []reservationProbeDecision{
		{ask: 80, granted: false}, {ask: 40, granted: true},
	}, rc.decisions)
	require.Equal(t, []*MMsgTaskTrigger{policy, large}, supp.triggers,
		"both requests must receive an admission attempt in one pass")
	require.Len(t, executor.tasks, 1)
	first := <-executor.tasks
	t.Cleanup(func() { first.doneCB.OnExecDone(nil) })
	require.Equal(t, "earlier small request", first.note)
	first.doneCB.OnExecDone(nil)
	rc.limit = 100
	clock.Advance(15 * time.Second)
	sched.doSched(nil, supp.todo)
	require.Len(t, executor.tasks, 1)
	second := <-executor.tasks
	t.Cleanup(func() { second.doneCB.OnExecDone(nil) })
	require.Equal(t, "later large request", second.note)
	second.doneCB.OnExecDone(nil)
	require.Equal(t, []reservationProbeDecision{
		{ask: 80, granted: false}, {ask: 40, granted: true}, {ask: 80, granted: true},
	}, rc.decisions)
	require.Same(t, policy, supp.triggers[0])
	require.Zero(t, rc.held)
}

func TestOldMergeCompletionCannotWakeReplacementTable(t *testing.T) {
	table := promotionTable(8908)
	clock := newFakeClock()
	sched := NewMergeScheduler(time.Hour,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}, clock)
	sched.Start()
	t.Cleanup(sched.Stop)
	oldSupporter := sched.supps[table.ID()]
	sched.Stop()
	// A table with the same ID can have a new supporter after the old one is
	// removed. An old task still owns its reservation and completion callback.
	rc := &reservationProbeRSC{limit: 100}
	_, granted := rc.Acquire(40)
	require.True(t, granted)
	oldSupporter.AddTask()
	observer := sched.taskObserverFactory(oldSupporter, 40, rc)
	observer.Admit()
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithAssignedTasks([]mergeTask{{eSize: 1}}))
	oldSupporter.todo.table = &droppedMergeTable{MergeTable: table}
	sched.doSched(nil, oldSupporter.todo)
	require.Empty(t, sched.pendingOneShots)
	require.Nil(t, sched.pq[:cap(sched.pq)][0], "the idle heap must release the dropped table")
	replacement := promotionTable(table.ID())
	sched.handleAddTable(replacement)
	newSupporter := sched.supps[table.ID()]
	require.NotSame(t, oldSupporter, newSupporter)
	due := newSupporter.todo.readyAt
	sched.Start()
	observer.OnExecDone(nil)
	answer, err := sched.Query(t.Context(), replacement)
	require.NoError(t, err)
	require.Equal(t, due.Sub(clock.Now()), answer.NextCheckDue)
	require.Zero(t, answer.PendingMergeCnt)
	require.Zero(t, rc.held)
}

func TestReservationReleaseCoalescesWithFullCommandQueue(t *testing.T) {
	sched := NewMergeScheduler(time.Hour, &dummyCatalogSource{}, &dummyExecutor{}, newFakeClock())
	// Hold the main loop still and saturate its command queue while completions arrive.
	sched.stopped.Store(false)
	for range cap(sched.msgChan) {
		sched.msgChan <- &MMsg{}
	}
	wake := sched.generation.Load().reservationReleased
	for range 2 {
		for range 100 {
			sched.notifyReservationReleased()
		}
		require.Len(t, wake, 1)
		<-wake
	}
}

func TestManualMergeRetrySurvivesMetadataCommit(t *testing.T) {
	table := promotionTable(8914)
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: 60}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	retry.assigns = []mergeTask{{eSize: 80, note: "retained after ALTER"}}
	sched.handleTaskTrigger(retry)
	sched.pq.Update(supp.todo, clock.Now())

	replacement := promotionTable(table.ID())
	sched.handleAddTable(replacement)
	require.Same(t, supp, sched.supps[table.ID()])
	require.Equal(t, replacement, supp.todo.table)
	require.Len(t, sched.pq, 1)
	require.Same(t, retry, supp.triggers[0])

	rc.limit = 100
	clock.Advance(manualMergeRetryWindow)
	sched.doSched(nil, supp.todo)
	require.Len(t, executor.tasks, 1)
	task := <-executor.tasks
	t.Cleanup(func() { task.doneCB.OnExecDone(nil) })
	require.Equal(t, "retained after ALTER", task.note)
	task.doneCB.OnExecDone(nil)
	require.Empty(t, supp.triggers)
	require.Zero(t, rc.held)
}

func TestExpiredManualMergeRetryReleasesMetadataUnderMemoryPressure(t *testing.T) {
	table := promotionTable(8915)
	clock := &observedRetryClock{fakeClock: newFakeClock(), resets: make(chan retryTimerReset, 8)}
	rc := newTestRscController(400 * mpool.MB)
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(strictRscController{rc})
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	retry.assigns = []mergeTask{{eSize: 500 * mpool.MB, note: "expire under pressure"}}
	sched.handleTaskTrigger(retry)
	sched.pq.Update(supp.todo, clock.Now())
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		select {
		case reset := <-clock.resets:
			if reset.delay <= 15*time.Second {
				goto timerArmed
			}
		case <-ctx.Done():
			t.Fatal("memory-pressure retry timer was not armed")
		}
	}
timerArmed:
	clock.Advance(manualMergeRetryWindow + manualMergeRetryGrace)
	for {
		answer, err := sched.Query(ctx, table)
		require.NoError(t, err)
		if answer.Triggers == "" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("expired retry remained queued under memory pressure")
		default:
		}
	}
	sched.Stop()
	require.Empty(t, supp.triggers)
	require.Nil(t, retry.assigns)
	require.Empty(t, executor.tasks)
	require.Empty(t, sched.pendingOneShots)
}

func TestExpiredManualMergeRetryReleasesMetadataWhilePaused(t *testing.T) {
	table := promotionTable(8917)
	clock := &observedRetryClock{fakeClock: newFakeClock(), resets: make(chan retryTimerReset, 4)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}, clock)
	sched.allPaused = true
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	retry.assigns = []mergeTask{{eSize: 1, note: "expire while paused"}}
	sched.handleTaskTrigger(retry)
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	select {
	case reset := <-clock.resets:
		require.Equal(t, manualMergeRetryWindow+manualMergeRetryGrace, reset.delay)
	case <-ctx.Done():
		t.Fatal("paused scheduler did not arm the retry expiry")
	}
	clock.Advance(manualMergeRetryWindow + manualMergeRetryGrace)
	for {
		answer, err := sched.Query(ctx, table)
		require.NoError(t, err)
		if answer.Triggers == "" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("paused scheduler retained the expired retry")
		default:
		}
	}
	sched.Stop()
	require.Empty(t, supp.triggers)
	require.Nil(t, retry.assigns)
}

func TestManualMergeRetryChecksRecoveredHeadroomBeforeDeadline(t *testing.T) {
	table := promotionTable(8916)
	clock := &observedRetryClock{fakeClock: newFakeClock(), resets: make(chan retryTimerReset, 8)}
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(2 * mpool.GB),
		budget:            700 * mpool.MB,
		decisions:         make(chan reservationProbeDecision, 2),
	}
	rc.reserved.Store(650 * mpool.MB)
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(15 * time.Second)
	retry.assigns = []mergeTask{{eSize: 80 * mpool.MB, note: "headroom recovered"}}
	sched.handleTaskTrigger(retry)
	sched.pq.Update(supp.todo, clock.Now())
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	select {
	case decision := <-rc.decisions:
		require.False(t, decision.granted)
	case <-ctx.Done():
		t.Fatal("initial retry admission did not run")
	}
	for {
		select {
		case reset := <-clock.resets:
			if reset.delay == 14*time.Second {
				goto finalCheckArmed
			}
		case <-ctx.Done():
			t.Fatal("retry check was not scheduled before expiry")
		}
	}
finalCheckArmed:
	clock.Advance(time.Second)
	rc.Release(650 * mpool.MB) // no merge-completion notification
	clock.Advance(13 * time.Second)
	select {
	case task := <-executor.tasks:
		t.Cleanup(func() { task.doneCB.OnExecDone(nil) })
		require.Equal(t, "headroom recovered", task.note)
		task.doneCB.OnExecDone(nil)
	case <-ctx.Done():
		t.Fatal("recovered headroom was missed before the retry deadline")
	}
	// The scheduler admits a task after its executor takes it, and a
	// completion that arrives first releases the reservation at admission. A
	// query is answered after that scheduling pass.
	_, err := sched.Query(ctx, table)
	require.NoError(t, err)
	require.Zero(t, rc.reserved.Load())
}

func TestNamedObjectMergeUsesVisibleStatisticsForAdmission(t *testing.T) {
	real := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 300*mpool.MB, 8192, 1, nil, 0),
		newTestObjectStats(t, 3, 4, 300*mpool.MB, 8192, 1, nil, 0),
	}
	named := make([]*objectio.ObjectStats, len(real))
	for i, stat := range real {
		named[i] = objectio.NewObjectStats()
		require.NoError(t, objectio.SetObjectStatsObjectName(named[i], stat.ObjectName()))
		require.Zero(t, named[i].Rows(), "inspect sends only object names")
	}
	base := promotionTable(8918)
	estimate := int64(mergesort.EstimateMergeSizeWithBlockRows(IterStats(real), base.GetBlockMaxRows()))
	require.Positive(t, estimate)
	for _, tc := range []struct {
		name        string
		visible     []*objectio.ObjectStats
		budget      int64
		headroom    int64
		wantAsk     bool
		wantGranted bool
	}{
		{name: "capacity denied", visible: real, budget: estimate - 1, wantAsk: true},
		{name: "capacity for only one named object", visible: real, budget: estimate - 1, headroom: estimate, wantAsk: true},
		{name: "capacity available", visible: real, budget: estimate + 1, wantAsk: true, wantGranted: true},
		{name: "one removed", visible: real[:1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := &reservationProbeTable{MergeTable: base, stats: tc.visible}
			headroom := tc.headroom
			if headroom == 0 {
				headroom = 6 * mpool.GB
			}
			rc := &manualMergeAdmissionProbe{
				testRscController: newTestRscController(headroom),
				budget:            tc.budget,
				decisions:         make(chan reservationProbeDecision, 2),
			}
			executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
			sched := NewMergeScheduler(time.Hour,
				&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, newFakeClock())
			sched.PatchTestRscController(rc)
			sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithByUser(true).
				WithAssignedTasks(NewMergeTaskFromSpecObjects(slices.Clone(named), 1)))
			sched.doSched(nil, sched.supps[table.ID()].todo)
			if tc.wantAsk {
				require.Equal(t, reservationProbeDecision{ask: estimate, granted: tc.wantGranted}, <-rc.decisions)
				if tc.wantGranted {
					require.Len(t, executor.tasks, 1)
					task := <-executor.tasks
					require.Equal(t, real, task.objs)
					task.doneCB.OnExecDone(nil)
					require.Empty(t, sched.supps[table.ID()].triggers)
				} else {
					require.Len(t, sched.supps[table.ID()].triggers, 1)
					require.Equal(t, real, sched.supps[table.ID()].triggers[0].assigns[0].objs)
				}
			} else {
				require.Empty(t, rc.decisions, "a missing object must never be admitted as a zero-byte task")
			}
			require.Empty(t, executor.tasks)
			require.Zero(t, rc.reserved.Load())
		})
	}
}

func TestNamedObjectRetryRejectsMissingInputAsAWhole(t *testing.T) {
	cata := catalog.MockCatalog(nil)
	table := catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(1, 999), 8922)
	a := catalog.MockCreatedObjectEntry2List(table, cata, false, types.BuildTS(1, 0))
	b := catalog.MockCreatedObjectEntry2List(table, cata, false, types.BuildTS(2, 0))
	task := mergeTask{objs: []*objectio.ObjectStats{a.GetObjectStats(), b.GetObjectStats()},
		resolveNamedObjects: true}
	objects, complete := resolveMergeTaskObjects(table, task)
	require.True(t, complete)
	require.Equal(t, []*catalog.ObjectEntry{a, b}, objects)

	require.NoError(t, table.RemoveEntry(a))
	objects, complete = resolveMergeTaskObjects(table, task)
	require.False(t, complete)
	require.Empty(t, objects)
	require.False(t, (&executor{}).executeFor(table, task), "the surviving input must not be submitted alone")

	// A drop can install a new catalog version after executor lookup.
	catalog.MockDroppedObjectEntry2List(b, types.BuildTS(3, 0))
	_, err := jobs.NewMergeObjectsTaskExact(nil, nil,
		[]*catalog.ObjectEntry{b}, nil, 0, false)
	require.ErrorContains(t, err, "specified merge object is no longer available")
}

func TestManualMergeRetryRetainsExecutorRejection(t *testing.T) {
	stat := newTestObjectStats(t, 1, 2, 16*mpool.MB, 8192, 1, nil, 0)
	table := &reservationProbeTable{MergeTable: promotionTable(8923), stats: []*objectio.ObjectStats{stat}}
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: mpool.GB}
	delayed := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	executor := &reservationProbeExecutor{delayed: delayed, rejectAt: 1}
	sched := NewMergeScheduler(time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithByUser(true).
		WithAssignedTasks(NewMergeTaskFromSpecObjects([]*objectio.ObjectStats{stat}, 1)))
	supp := sched.supps[table.ID()]
	sched.doSched(nil, supp.todo)
	require.Empty(t, delayed.tasks)
	require.Len(t, supp.triggers, 1, "an executor rejection must retain the acknowledged request")
	require.Zero(t, rc.held)

	clock.Advance(time.Second)
	sched.doSched(nil, supp.todo)
	require.Len(t, delayed.tasks, 1)
	accepted := <-delayed.tasks
	t.Cleanup(func() { accepted.doneCB.OnExecDone(nil) })
	require.Equal(t, []*objectio.ObjectStats{stat}, accepted.objs)
	require.Empty(t, supp.triggers)
	accepted.doneCB.OnExecDone(nil)
	require.Zero(t, rc.held)
}

func TestEmptyVacuumTriggersBackOffOnlyOncePerPass(t *testing.T) {
	table := promotionTable(8924)
	clock := newFakeClock()
	const interval = 5 * time.Second
	sched := NewMergeScheduler(interval,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
	supp := sched.supps[table.ID()]
	for range 32 {
		supp.triggers = append(supp.triggers,
			NewMMsgTaskTrigger(table).WithTombstone(DefaultTombstoneOpts))
	}
	sched.doSched(nil, supp.todo)
	require.Empty(t, supp.triggers)
	require.Equal(t, 2*interval, supp.nextDue)
	require.Equal(t, clock.Now().Add(2*interval), supp.todo.readyAt)

	// The next scan is a separate pass and may apply the usual backoff once.
	sched.doSched(nil, supp.todo)
	require.Equal(t, 4*interval, supp.nextDue)

	// Separate vacuum notifications can also wake an otherwise idle table.
	for range 64 {
		sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithTombstone(DefaultTombstoneOpts))
		sched.doSched(nil, supp.todo)
		require.Positive(t, supp.nextDue)
		require.LessOrEqual(t, supp.nextDue, 24*time.Hour)
	}
	require.Equal(t, clock.Now().Add(24*time.Hour), supp.todo.readyAt)
}

func TestDeniedManualMergeAtRetryDeadlineIsRetired(t *testing.T) {
	table := promotionTable(8921)
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: 60}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(15 * time.Second)
	retry.assigns = []mergeTask{{eSize: 80, note: "final denial"}}
	sched.handleTaskTrigger(retry)
	clock.Advance(15 * time.Second)
	sched.doSched(nil, supp.todo)
	require.Equal(t, []reservationProbeDecision{{ask: 80, granted: false}}, rc.decisions)
	require.Empty(t, supp.triggers)
	require.Empty(t, executor.tasks)
	require.Zero(t, rc.held)
}

func TestLateDeadlineCheckGetsOneFinalAdmissionAttempt(t *testing.T) {
	table := promotionTable(8919)
	clock := newFakeClock()
	rc := &reservationProbeRSC{limit: 60}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(15 * time.Second)
	retry.assigns = []mergeTask{{eSize: 80, note: "late final check"}}
	sched.handleTaskTrigger(retry)
	sched.pq.Update(supp.todo, clock.Now())
	sched.doSched(nil, supp.todo)
	require.Equal(t, []reservationProbeDecision{{ask: 80, granted: false}}, rc.decisions)
	require.Len(t, supp.triggers, 1)

	clock.Advance(14*time.Second + 500*time.Millisecond)
	rc.limit = 100                        // capacity returned after the last pre-deadline check
	clock.Advance(501 * time.Millisecond) // the final check is handled slightly late
	sched.doSched(nil, supp.todo)
	require.Len(t, executor.tasks, 1)
	task := <-executor.tasks
	require.Equal(t, "late final check", task.note)
	task.doneCB.OnExecDone(nil)
	require.Empty(t, supp.triggers)
	require.Zero(t, rc.held)
	clock.Advance(manualMergeRetryGrace)
	sched.doSched(nil, supp.todo)
	require.Empty(t, executor.tasks, "the grace period cannot repeat an admitted request")
}

func TestDelayedVacuumCheckKeepsScheduledTableReference(t *testing.T) {
	base := promotionTable(8920)
	item := &blockingMergeTombstoneItem{stats: newTestObjectStats(t, 1, 2,
		3*options.DefaultMaxOsizeObjBytes, 1, 0, nil, 0)}
	table := &blockingMergeTable{MergeTable: base, item: item}
	clock := newFakeClock()
	sched := NewMergeScheduler(time.Hour,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, &dummyExecutor{}, clock)
	generation := newMergeSchedulerGeneration()
	sched.fallbackSchedVacuumCheck(generation)
	replacement := promotionTable(table.ID())
	sched.handleAddTable(replacement)
	clock.Advance(10 * time.Minute)
	select {
	case msg := <-sched.msgChan:
		require.Equal(t, MMsgKindTrigger, msg.Kind)
		require.Same(t, table, msg.Value.(*MMsgTaskTrigger).table)
	case <-time.After(2 * time.Second):
		t.Fatal("scheduled vacuum check was not delivered")
	}
	require.Equal(t, replacement, sched.supps[table.ID()].todo.table)
}

func TestManualMergeRetryRechecksAfterMemoryPressure(t *testing.T) {
	table := promotionTable(8908)
	clock := &observedRetryClock{fakeClock: newFakeClock(), resets: make(chan retryTimerReset, 8)}
	rc := newTestRscController(400 * mpool.MB)
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(strictRscController{rc})
	supp := sched.supps[table.ID()]
	retry := NewMMsgTaskTrigger(table).WithByUser(true)
	retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	retry.assigns = []mergeTask{{eSize: 500 * mpool.MB, note: "pressure retry"}}
	sched.handleTaskTrigger(retry)
	sched.pq.Update(supp.todo, clock.Now())
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	answer, err := sched.Query(ctx, table)
	require.NoError(t, err)
	require.NotEmpty(t, answer.Triggers)
	require.Empty(t, executor.tasks)
	// The query reply can precede the next loop iteration. Wait until the
	// denied retry has actually armed its timer.
	for {
		select {
		case reset := <-clock.resets:
			if reset.delay <= 15*time.Second {
				goto retryArmed
			}
		case <-ctx.Done():
			t.Fatal("low-memory retry timer was not armed")
		}
	}
retryArmed:
	rc.limit.Store(600 * mpool.MB)
	clock.Advance(15 * time.Second)
	for {
		select {
		case task := <-executor.tasks:
			t.Cleanup(func() { task.doneCB.OnExecDone(nil) })
			require.Equal(t, "pressure retry", task.note)
			task.doneCB.OnExecDone(nil)
			goto retryCompleted
		case reset := <-clock.resets:
			if !reset.at.Before(clock.Now()) && reset.delay <= 15*time.Second {
				clock.Advance(reset.delay)
			}
		case <-ctx.Done():
			t.Fatal("the scheduler did not recheck the queued manual retry")
		}
	}
retryCompleted:
	_, err = sched.Query(ctx, table)
	require.NoError(t, err)
	require.Zero(t, rc.reserved.Load())
}

func TestDeferredMergeWakesWhenAnotherTableReleasesMemory(t *testing.T) {
	tableA := promotionTable(8909)
	tableB := promotionTable(8910)
	clock := newFakeClock()
	objects := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 300*mpool.MB, 2, 1, nil, 0),
		newTestObjectStats(t, 2, 3, 300*mpool.MB, 2, 1, nil, 0),
	}
	estimate := int64(mergesort.EstimateMergeSizeWithBlockRows(
		IterStats(objects), tableB.GetBlockMaxRows()))
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		budget:            estimate,
		decisions:         make(chan reservationProbeDecision, 16),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
	sched := NewMergeScheduler(5*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{tableA, tableB}}, executor, clock)
	sched.PatchTestRscController(rc)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(tableB).WithByUser(true).
		WithAssignedTasks(NewMergeTaskFromSpecObjects(objects, 1)))
	sched.doSched(nil, sched.supps[tableB.ID()].todo)
	require.Len(t, executor.tasks, 1)
	busy := <-executor.tasks
	t.Cleanup(func() { busy.doneCB.OnExecDone(nil) })
	require.Equal(t, estimate, rc.reserved.Load())

	// Table A's already denied request has its final scheduled retry at 60s.
	// Release B's reservation at 58s, after A's 55s check.
	retry := NewMMsgTaskTrigger(tableA).WithByUser(true)
	retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
	retry.assigns = []mergeTask{{eSize: int(estimate), note: "other table retry"}}
	suppA := sched.supps[tableA.ID()]
	sched.handleTaskTrigger(retry)
	sched.pq.Update(suppA.todo, clock.Now())
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	query := func() *QueryAnswer {
		answer, err := sched.Query(ctx, tableA)
		require.NoError(t, err)
		return answer
	}
	require.NotEmpty(t, query().Triggers)
	for range 11 {
		clock.Advance(5 * time.Second)
		require.NotEmpty(t, query().Triggers)
	}
	require.Empty(t, executor.tasks)
	clock.Advance(3 * time.Second)
	busy.doneCB.OnExecDone(nil)
	select {
	case admitted := <-executor.tasks:
		t.Cleanup(func() { admitted.doneCB.OnExecDone(nil) })
		require.Equal(t, "other table retry", admitted.note)
		admitted.doneCB.OnExecDone(nil)
	case <-ctx.Done():
		t.Fatal("another table's released reservation did not wake the retry before expiry")
	}
	require.Empty(t, query().Triggers)
	require.Zero(t, rc.reserved.Load())
}

func BenchmarkMergeRetryWithIdleTables(b *testing.B) {
	for _, tables := range []int{100, 10000} {
		b.Run(fmt.Sprintf("tables-%d", tables), func(b *testing.B) {
			clock := newFakeClock()
			sched := NewMergeScheduler(time.Minute, &dummyCatalogSource{}, &dummyExecutor{}, clock)
			for id := 1; id <= tables; id++ {
				sched.handleAddTable(promotionTable(uint64(id)))
			}
			retry := NewMMsgTaskTrigger(sched.supps[1].todo.table).WithByUser(true).
				WithAssignedTasks([]mergeTask{{eSize: 1}})
			retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
			sched.handleTaskTrigger(retry)
			now := clock.Now()
			for b.Loop() {
				sched.handleReservationReleased()
				sched.pruneExpiredManualRetries(now)
			}
		})
	}
}

func TestVacuumRescansAfterAdmissionDenial(t *testing.T) {
	table := promotionTable(8911)
	clock := newFakeClock()
	objects := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 300*mpool.MB, 2, 1, nil, 0),
	}
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		decisions:         make(chan reservationProbeDecision, 2),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	opts := NewVacuumOpts()
	opts.HollowTopK = 2 // one candidate is not a full batch
	opts.testInject = &vacuumTestInject{compactTask: []mergeTask{{objs: objects, level: 1}}}
	gen := sched.generation.Load()
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithVacuumCheck(opts))
	supp := sched.supps[table.ID()]
	sched.doSched(gen, supp.todo)
	scan := takeVacuumScan(t, sched, gen)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(gen, <-scan.result)
	require.Len(t, rc.decisions, 1)
	require.False(t, (<-rc.decisions).granted)
	require.Empty(t, executor.tasks)
	require.Len(t, supp.triggers, 1, "retain the scan request only")
	require.Empty(t, supp.triggers[0].assigns)
	require.True(t, supp.triggers[0].retryUntil.IsZero())

	sched.handleSwitch(MMsgSwitch{Table: table, On: false})
	rc.budget = 6 * mpool.GB
	clock.Advance(15 * time.Minute)
	sched.doSched(gen, supp.todo)
	require.Empty(t, gen.ioChan, "paused tables must not scan")
	require.Len(t, supp.triggers, 1)

	// The next attempt must use fresh catalog candidates rather than the old
	// rejected objects.
	replacement := newTestObjectStats(t, 1, 2, 100*mpool.MB, 2, 1, nil, 0)
	opts.testInject.compactTask[0].objs = []*objectio.ObjectStats{replacement}
	sched.handleSwitch(MMsgSwitch{Table: table, On: true})
	clock.Advance(time.Second)
	sched.doSched(gen, supp.todo)
	scan = takeVacuumScan(t, sched, gen)
	sched.ioVacuumCheck(scan)
	sched.handleVacuumResult(gen, <-scan.result)
	require.Len(t, executor.tasks, 1)
	admitted := <-executor.tasks
	t.Cleanup(func() { admitted.doneCB.OnExecDone(nil) })
	require.Same(t, replacement, admitted.objs[0])
	admitted.doneCB.OnExecDone(nil)
	require.Empty(t, supp.triggers)
	require.Empty(t, sched.pendingOneShots)
	require.Zero(t, rc.reserved.Load())
}

func TestManualMergeRetryDrainsDeepQueue(t *testing.T) {
	table := promotionTable(8912)
	clock := newFakeClock()
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		budget:            60,
		decisions:         make(chan reservationProbeDecision, 4),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	supp := sched.supps[table.ID()]
	supp.paused = true
	for i, size := range []int{40, 80, 80, 80} {
		retry := NewMMsgTaskTrigger(table).WithByUser(true)
		retry.retryUntil = clock.Now().Add(manualMergeRetryWindow)
		retry.assigns = []mergeTask{{eSize: size, note: fmt.Sprintf("request %d", i)}}
		sched.handleTaskTrigger(retry)
	}
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	answer, err := sched.Query(ctx, table) // main-loop barrier
	require.NoError(t, err)
	require.EqualValues(t, 1, answer.DataMergeCnt)
	for _, want := range []reservationProbeDecision{
		{ask: 80, granted: false},
		{ask: 80, granted: false},
		{ask: 80, granted: false},
		{ask: 40, granted: true},
	} {
		select {
		case got := <-rc.decisions:
			require.Equal(t, want, got)
		case <-ctx.Done():
			t.Fatal("a queued manual request did not get an admission attempt")
		}
	}
	select {
	case task := <-executor.tasks:
		t.Cleanup(func() { task.doneCB.OnExecDone(nil) })
		require.Equal(t, "request 0", task.note)
		task.doneCB.OnExecDone(nil)
	case <-ctx.Done():
		t.Fatal("the fitting request was not admitted before its retry deadline")
	}
}

func TestDeferredMergeOwnsGatheredTasksAcrossTriggers(t *testing.T) {
	table := promotionTable(8913)
	clock := newFakeClock()
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		decisions:         make(chan reservationProbeDecision, 2),
	}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}},
		&delayedCompletionExecutor{tasks: make(chan mergeTask, 1)}, clock)
	sched.PatchTestRscController(rc)
	firstObjs := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 300*mpool.MB, 2, 1, nil, 0),
	}
	secondObjs := []*objectio.ObjectStats{
		newTestObjectStats(t, 3, 4, 300*mpool.MB, 2, 1, nil, 0),
	}
	first := NewMMsgTaskTrigger(table).WithByUser(true).
		WithAssignedTasks(NewMergeTaskFromSpecObjects(firstObjs, 1))
	second := NewMMsgTaskTrigger(table).WithByUser(true).
		WithAssignedTasks(NewMergeTaskFromSpecObjects(secondObjs, 1))
	supp := sched.supps[table.ID()]
	supp.triggers = []*MMsgTaskTrigger{first, second}
	sched.doSched(nil, supp.todo)
	require.Len(t, supp.triggers, 2)
	require.Equal(t, firstObjs, supp.triggers[0].assigns[0].objs)
	require.Equal(t, secondObjs, supp.triggers[1].assigns[0].objs)
	for _, task := range sched.pad.revisedResults[:cap(sched.pad.revisedResults)] {
		require.Empty(t, task.objs, "the reusable pad must release gathered object references")
	}
	require.Zero(t, rc.reserved.Load())
}

func TestQueuedOneShotWakesAfterEarlierTaskCompletes(t *testing.T) {
	table := promotionTable(8914)
	clock := newFakeClock()
	firstObjs := []*objectio.ObjectStats{
		newTestObjectStats(t, 1, 2, 300*mpool.MB, 2, 1, nil, 0),
	}
	secondObjs := []*objectio.ObjectStats{
		newTestObjectStats(t, 3, 4, 300*mpool.MB, 2, 1, nil, 0),
	}
	estimate := int64(mergesort.EstimateMergeSizeWithBlockRows(
		IterStats(firstObjs), table.GetBlockMaxRows()))
	rc := &manualMergeAdmissionProbe{
		testRscController: newTestRscController(6 * mpool.GB),
		budget:            estimate,
		decisions:         make(chan reservationProbeDecision, 2),
	}
	executor := &delayedCompletionExecutor{tasks: make(chan mergeTask, 2)}
	sched := NewMergeScheduler(100*time.Second,
		&dummyCatalogSource{initTables: []catalog.MergeTable{table}}, executor, clock)
	sched.PatchTestRscController(rc)
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithByUser(true).
		WithAssignedTasks(NewMergeTaskFromSpecObjects(firstObjs, 1)))
	sched.handleTaskTrigger(NewMMsgTaskTrigger(table).WithByUser(true).
		WithAssignedTasks(NewMergeTaskFromSpecObjects(secondObjs, 1)))
	sched.Start()
	t.Cleanup(sched.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	answer, err := sched.Query(ctx, table)
	require.NoError(t, err)
	require.EqualValues(t, 1, answer.DataMergeCnt)
	first := <-executor.tasks
	t.Cleanup(func() { first.doneCB.OnExecDone(nil) })
	require.Equal(t, secondObjs, first.objs)
	first.doneCB.OnExecDone(nil)
	select {
	case second := <-executor.tasks:
		t.Cleanup(func() { second.doneCB.OnExecDone(nil) })
		require.Equal(t, firstObjs, second.objs)
		second.doneCB.OnExecDone(nil)
		_, err := sched.Query(ctx, table)
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("an earlier task's completion did not wake queued one-shot work")
	}
	require.Zero(t, rc.reserved.Load())
}
