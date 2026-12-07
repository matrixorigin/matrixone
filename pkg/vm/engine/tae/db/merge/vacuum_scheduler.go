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

package merge

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"go.uber.org/zap"
)

// Keep the existing default TopK as the maximum number of automatic compact
// candidates in one batch. Larger configured TopKs progress through rescans.
const (
	maxVacuumBatchCandidates = 10
	minVacuumDenialBackoff   = time.Minute
	maxVacuumDenialBackoff   = time.Hour
)

// vacuumScan is the scheduler-wide slot, from dispatch through consumption of
// the result. The main loop owns the intent in supp.triggers; the I/O loop
// reads only the captured table and options. No second scan can be queued while
// the slot contains a result, even across Stop/Start.
type vacuumScan struct {
	generation *mergeSchedulerGeneration
	supp       *todoSupporter
	trigger    *MMsgTaskTrigger
	table      catalog.MergeTable
	opts       VacuumOpts
	ctx        context.Context
	cancel     context.CancelFunc
	result     chan vacuumResult
}

type vacuumResult struct {
	scan           *vacuumScan
	tasks          []mergeTask
	more           bool
	mergeTombstone bool
	err            error
}

func (b *MMsgTaskTrigger) isVacuumRequest() bool {
	return b.expire.IsZero() && b.vacuum != nil &&
		b.l0 == nil && b.ln == nil && b.tomb == nil && len(b.assigns) == 0
}

// Resolve policy at dispatch, not at enqueue time: ordinary background
// intents outlive a temporary patch, while patch-only intents still expire.
func vacuumOptions(supp *todoSupporter, request *MMsgTaskTrigger, now time.Time) VacuumOpts {
	opts := *request.vacuum
	if !request.byUser {
		if len(supp.triggers) > 0 {
			patch := supp.triggers[0]
			if !patch.expire.IsZero() && !now.After(patch.expire) && patch.vacuum != nil {
				opts = *patch.vacuum
			}
		}
		opts.HollowTopK = min(opts.HollowTopK, maxVacuumBatchCandidates)
	}
	return opts
}

func (a *MergeScheduler) cancelStaleVacuumOptions(supp *todoSupporter, now time.Time) {
	if scan := a.vacuumInFlight.Load(); scan != nil && scan.supp == supp &&
		scan.opts != vacuumOptions(supp, scan.trigger, now) {
		scan.cancel()
	}
}

func (a *MergeScheduler) queueVacuumRequest(supp *todoSupporter, request *MMsgTaskTrigger) *MMsgTaskTrigger {
	now := a.clock.Now()
	if !request.byUser {
		for _, pending := range supp.triggers {
			if pending.byUser || !pending.isVacuumRequest() {
				continue
			}
			// A durable background intent subsumes a patch-only intent.
			// Keep its underlying options and lifetime; the live patch
			// supplies effective options only while it is valid.
			if pending.retryUntil.IsZero() && !request.retryUntil.IsZero() {
				a.cancelStaleVacuumOptions(supp, now)
				return pending
			}
			changed := *pending.vacuum != *request.vacuum
			if changed && !request.retryUntil.IsZero() {
				// A new explicit policy may try its changed options.
				pending.vacuumAfter = request.vacuumAfter
			}
			// Only the main loop owns the intent. The I/O loop reads its
			// captured options, so a deadline-only update needs no restart.
			pending.vacuum = request.vacuum
			pending.retryUntil = request.retryUntil
			a.cancelStaleVacuumOptions(supp, now)
			if changed && !now.Before(pending.vacuumAfter) {
				a.pq.Update(supp.todo, now)
			}
			return pending
		}
	}
	if request.byUser {
		supp.triggers = append(supp.triggers, request)
	} else {
		// Background checks must not delay explicit one-shot merge work.
		supp.requeueManualRetry(request)
	}
	a.pendingOneShots[supp] = struct{}{}
	a.pq.Update(supp.todo, now)
	return request
}

// A new patch updates both the policy and any waiting/in-flight scan that
// belongs to the previous live patch. Non-vacuum patches need not start scans.
func (a *MergeScheduler) updatePolicyVacuumRequest(supp *todoSupporter, msg *MMsgTaskTrigger, hadLivePatch bool) {
	defer a.cancelStaleVacuumOptions(supp, a.clock.Now())
	patch := supp.triggers[0]
	if patch.vacuum == nil || a.clock.Now().After(patch.expire) {
		return
	}
	if msg.vacuum == nil {
		if !hadLivePatch || !slices.ContainsFunc(supp.triggers, func(t *MMsgTaskTrigger) bool {
			return t.isVacuumRequest() && !t.byUser && !t.retryUntil.IsZero()
		}) {
			return
		}
	}
	request := NewMMsgTaskTrigger(supp.todo.table).WithVacuumCheck(patch.vacuum)
	request.retryUntil = patch.expire
	a.queueVacuumRequest(supp, request)
}

func (a *MergeScheduler) removeVacuumRequest(supp *todoSupporter, request *MMsgTaskTrigger) {
	if i := slices.Index(supp.triggers, request); i >= 0 {
		supp.triggers = slices.Delete(supp.triggers, i, i+1)
	}
}

func (a *MergeScheduler) vacuumRetryDelay() time.Duration {
	return min(max(a.baseInterval, time.Second), 10*time.Second)
}

// The per-intent timestamp gates scans independently of the table's ordinary
// merge schedule. Object notifications and unrelated merge completions can
// advance todoPQ, but cannot make a denied scan runnable before its cooldown.
func (a *MergeScheduler) deferVacuum(supp *todoSupporter, request *MMsgTaskTrigger, delay time.Duration) {
	a.removeVacuumRequest(supp, request)
	now := a.clock.Now()
	if due := now.Add(delay); due.After(request.vacuumAfter) {
		request.vacuumAfter = due
	}
	supp.requeueManualRetry(request)
	// Give ordinary merge policy and other one-shots an opportunity now.
	// Paused tables skip automatic intents without hiding manual requests.
	a.pq.Update(supp.todo, now)
}

func (a *MergeScheduler) vacuumReadyOnRelease(supp *todoSupporter, now time.Time) bool {
	// Preserve the immediate wake for normal one-shot/assigned work. A
	// vacuum-only waiter must not invalidate its cooldown or poll a busy slot.
	for _, trigger := range supp.triggers {
		if !trigger.expire.IsZero() {
			continue
		}
		if !trigger.isVacuumRequest() {
			return true
		}
		if (!supp.paused || trigger.byUser) && !now.Before(trigger.vacuumAfter) &&
			(trigger.retryUntil.IsZero() || !now.After(trigger.retryUntil)) &&
			a.vacuumInFlight.Load() == nil {
			return true
		}
	}
	return false
}

// A manual retry deadline governs waiting for a scan to start, not the time
// spent inside a successfully started scan. Policy patches still expire
// strictly while an in-flight scan is running.
func (a *MergeScheduler) oneShotExpiry(trigger *MMsgTaskTrigger) time.Time {
	if trigger.retryUntil.IsZero() {
		return time.Time{}
	}
	if trigger.isVacuumRequest() {
		if scan := a.vacuumInFlight.Load(); trigger.byUser && scan != nil &&
			scan.trigger == trigger && scan.ctx.Err() == nil {
			return time.Time{}
		}
		return trigger.retryUntil.Add(time.Nanosecond)
	}
	return trigger.retryUntil.Add(manualMergeRetryGrace)
}

func (a *MergeScheduler) scheduleVacuum(generation *mergeSchedulerGeneration, supp *todoSupporter, request *MMsgTaskTrigger) bool {
	if generation == nil || a.allPaused || supp.paused && !request.byUser || a.rc.Available() < mergePauseHeadroom ||
		a.clock.Now().Before(request.vacuumAfter) || a.vacuumInFlight.Load() != nil {
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	scan := &vacuumScan{
		generation: generation,
		supp:       supp,
		trigger:    request,
		table:      supp.todo.table,
		opts:       vacuumOptions(supp, request, a.clock.Now()),
		ctx:        ctx,
		cancel:     cancel,
		result:     make(chan vacuumResult, 1),
	}
	if !a.vacuumInFlight.CompareAndSwap(nil, scan) {
		cancel()
		return false
	}
	if !a.sendIOForGeneration(generation, &MMsg{Kind: MMsgKindVacuumCheck, Value: scan}) {
		a.finishVacuum(scan)
		return false
	}
	supp.lastVacuumCheckTime = a.clock.Now()
	a.pq.Update(supp.todo, a.clock.Now().Add(min(max(a.baseInterval/2, time.Second), 10*time.Second)))
	return true
}

func (a *MergeScheduler) cancelVacuum(generation *mergeSchedulerGeneration) {
	if scan := a.vacuumInFlight.Load(); scan != nil && scan.generation == generation {
		scan.cancel()
	}
}

func (a *MergeScheduler) finishVacuum(scan *vacuumScan) {
	scan.cancel()
	a.vacuumInFlight.CompareAndSwap(scan, nil)
}

func (a *MergeScheduler) ioVacuumCheck(scan *vacuumScan) {
	result := vacuumResult{scan: scan}
	// One producer, one buffered result: never block the I/O loop waiting for
	// the main loop, including when it is stopping or the message queue is full.
	defer func() { scan.result <- result }()
	stats, err := CalculateVacuumStats(scan.ctx, scan.table, &scan.opts, a.clock.Now())
	if err != nil {
		result.err = err
		if scan.ctx.Err() == nil {
			logutil.Warn("MergeExecutorEvent",
				zap.String("warn", "calculate vacuum stats"),
				zap.String("table", scan.table.GetNameDesc()), zap.Error(err))
		}
		return
	}

	result.tasks = GatherCompactTasks(scan.ctx, stats)
	result.more = scan.opts.HollowTopK > 0 && len(result.tasks) >= scan.opts.HollowTopK
	result.mergeTombstone = stats.DelVacuumPercent > 0.5
	logutil.Info("MergeExecutorEvent-VacuumCheck",
		zap.String("table", scan.table.GetNameDesc()),
		zap.String("tombstone", fmt.Sprintf("%.2g", stats.DelVacuumPercent)),
		zap.String("data", fmt.Sprintf("%.2g", stats.DataVacuumPercent)),
		zap.Duration("max-age", stats.MaxCreateAgo.Round(time.Second)),
		zap.Int("compact-threshold", stats.DataVacuumScoreToCompact),
		zap.Int("compact-tasks", len(result.tasks)))
}

func (a *MergeScheduler) handleVacuumResult(generation *mergeSchedulerGeneration, result vacuumResult) {
	scan := result.scan
	if scan.generation != generation || a.vacuumInFlight.Load() != scan {
		return
	}
	defer a.finishVacuum(scan)

	supp, request := scan.supp, scan.trigger
	if a.supps[scan.table.ID()] != supp || supp.todo.table.HasDropCommitted() {
		return
	}
	// Options may have changed while I/O was running. Keep the newer intent
	// and discard this result rather than admitting work for the old options.
	if !slices.Contains(supp.triggers, request) {
		a.pq.Update(supp.todo, a.clock.Now())
		return
	}

	now := a.clock.Now()
	expired := !request.retryUntil.IsZero() && now.After(request.retryUntil)
	if expired && !request.byUser {
		a.removeVacuumRequest(supp, request)
		a.finishVacuumRequest(supp)
		return
	}

	// The original lightweight intent survives cancellation or a closed
	// memory gate, provided its waiting deadline is still live.
	if scan.ctx.Err() != nil || scan.opts != vacuumOptions(supp, request, now) ||
		a.allPaused || supp.paused && !request.byUser ||
		supp.mergingTaskCnt.Load() > 0 || a.rc.Available() < mergePauseHeadroom {
		if expired {
			a.removeVacuumRequest(supp, request)
			a.finishVacuumRequest(supp)
		} else {
			a.deferVacuum(supp, request, 0)
		}
		return
	}

	a.removeVacuumRequest(supp, request)
	if result.err == nil {
		trigger := NewMMsgTaskTrigger(supp.todo.table).WithAssignedTasks(result.tasks)
		if result.mergeTombstone {
			trigger.WithTombstone(DefaultTombstoneOpts.Clone().WithOneShot(true))
		}
		// Admission is ephemeral: on denial retain only the scan intent.
		tasks := a.pad.gatherByTrigger(context.Background(), trigger, supp.lastMergeTime, a.rc)
		defer a.pad.Reset()
		admitted, denied := a.admitTasks(supp, tasks, a.clock.Now(), nil)
		if admitted {
			supp.nextDue = a.baseInterval
		}
		a.maybeRequestVacuum(supp, request.vacuum)
		now = a.clock.Now()
		expired = !request.retryUntil.IsZero() && now.After(request.retryUntil)
		if denied && request.byUser && expired {
			// A retry that started in time gets its final admission attempt,
			// but cannot start another scan after its deadline.
			denied = false
			if !admitted {
				a.finishVacuumRequest(supp)
				return
			}
		}
		if denied || result.more {
			next := request
			if !denied {
				// Full batches continue automatically, even after manual scans.
				next = NewMMsgTaskTrigger(supp.todo.table).WithVacuumCheck(request.vacuum)
				if !request.byUser {
					next.retryUntil = request.retryUntil
				}
			} else if next.byUser && next.retryUntil.IsZero() {
				next.retryUntil = now.Add(manualMergeRetryWindow)
			}
			// Preserve a newer automatic request queued during I/O.
			if !next.byUser {
				for _, pending := range supp.triggers {
					if !pending.byUser && pending.isVacuumRequest() {
						next = pending
						break
					}
				}
			}
			if !slices.Contains(supp.triggers, next) {
				next = a.queueVacuumRequest(supp, next)
			}
			delay := a.vacuumRetryDelay()
			if !admitted && !next.byUser {
				// Raw headroom can exceed the scan gate while no task fits
				// the actual admission budget. Back off costly rescans,
				// independently of other tables' completion notifications.
				supp.nextDue = min(max(2*min(supp.nextDue, maxVacuumDenialBackoff), minVacuumDenialBackoff), maxVacuumDenialBackoff)
				delay = supp.nextDue
			}
			a.deferVacuum(supp, next, delay)
			return
		}
	}

	a.finishVacuumRequest(supp)
}

func (a *MergeScheduler) finishVacuumRequest(supp *todoSupporter) {
	if !supp.hasPendingOneShot() {
		delete(a.pendingOneShots, supp)
	}
	// A normal trigger or short-lived policy patch may have arrived while
	// the table was scanning. Give it a turn before restoring idle backoff.
	a.pq.Update(supp.todo, a.clock.Now())
}

func (a *MergeScheduler) maybeRequestVacuum(supp *todoSupporter, opts *VacuumOpts) {
	if supp.vaccumTrigCount < bigDataTaskCntThreshold {
		return
	}
	supp.vaccumTrigCount %= bigDataTaskCntThreshold
	if a.clock.Since(supp.lastVacuumCheckTime) > 2*time.Minute {
		if len(supp.triggers) > 0 {
			patch := supp.triggers[0]
			if !patch.expire.IsZero() && opts == patch.vacuum {
				opts = nil
				if supp.baseTrigger != nil {
					opts = supp.baseTrigger.vacuum
				}
			}
		}
		if opts == nil {
			opts = DefaultVacuumOpts
		}
		a.queueVacuumRequest(supp, NewMMsgTaskTrigger(supp.todo.table).WithVacuumCheck(opts))
	}
}

// Admit tasks using the shared reservation lifecycle. The caller decides
// whether a denied task needs an exact manual retry or only a fresh scan.
func (a *MergeScheduler) admitTasks(supp *todoSupporter, tasks []mergeTask, now time.Time, onDenied func(mergeTask)) (admitted, denied bool) {
	rc := a.rc
	for _, task := range tasks {
		if _, granted := rc.Acquire(int64(task.eSize)); !granted {
			denied = true
			if onDenied != nil {
				onDenied(task)
			}
			continue
		}
		task.doneCB = a.taskObserverFactory(supp, task.eSize, rc)
		if a.executor.ExecuteFor(supp.todo.table, task) {
			admitted = true
			supp.AddTask()
			task.doneCB.Admit()
			if task.isTombstone {
				supp.totalTombstoneMergeCnt++
			} else {
				supp.totalDataMergeCnt++
			}
			if !task.isTombstone && task.oSize > options.DefaultMaxOsizeObjBytes {
				supp.vaccumTrigCount++
			}
			supp.lastMergeTime = now
		} else {
			rc.Release(int64(task.eSize))
			denied = true
			if onDenied != nil {
				onDenied(task)
			}
		}
	}
	return
}
