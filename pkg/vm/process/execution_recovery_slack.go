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

package process

import "math"

// Recovery slack.
//
// A recovery floor which grows in many small raises, such as the group
// operator's (one per input chunk that adds groups), would take the full
// admission path for each raise: the cap and memory-sample checks under b.mu,
// and four metric updates. A generation may instead hold optional recovery
// slack: bytes charged to its query and CN ledger that no floor owns. A raise
// which fits in the slack moves bytes from the slack to the floor, and the
// floor itself stays exact.
//
// The raise takes the slack with one atomic operation on the generation's
// recoverySlackLeft, without b.mu. b.mu is CN-wide: when every raise took it,
// all group workers of a statement queued on it (TPC-H Q18 at 32 cores: about
// 0.8 s of lock wait per statement). The ledger learns of the draws lazily:
// g.recoverySlack, guarded by b.mu, is the slack the ledger still counts, and
// syncing g under b.mu moves the difference, the bytes drawn since the last
// sync, from slack to floor. Raises only take from recoverySlackLeft; adding
// to it, emptying it or freezing it holds b.mu. So a sync never loses a draw:
// a draw that races it is seen by the next sync, and one that races a release
// or a freeze fails its CAS and takes the locked path. Every path that charges, releases or reads g's
// ledger syncs g first, so the ledger, the peak and every reader are exact
// as before.
//
// Slack never displaces required work:
//   - A generation holds at most one step of slack, and a step of
//     recoverySlackFrozen or more is never admitted as slack. It is admitted
//     only when the ledger admits it as it stands, without a refresh;
//     otherwise the raise is admitted exactly.
//   - acquireMemoryLocked, the one place memory is charged, releases all
//     slack before it would reject a request, in whichever order the slack
//     and the request arrived.
//   - A raise draws on slack only while the CN is within its cap, which a
//     lowered cap can leave it above: lowering the cap below the CN's usage
//     sets recoverySlackFrozen in every generation's balance under b.mu, so
//     every later CAS, including one prepared from an earlier read, fails.
//     The locked path checks the cap and unfreezes the generation once the
//     CN is within it again. A draw adds no charged bytes, so the memory
//     sample, which bounds their growth, needs no new check.
//   - Closing the budget, a generation, or any of its recovery capacities,
//     releases the generation's slack.
//   - The ledger's readers (Used, AggregateUsed, the snapshots, peak,
//     AvailableMemory and RetainedLimit) do not count slack. The CN-wide
//     readers AggregateUsed and the budget's snapshot sync every generation
//     at one instant (syncAllRecoverySlackLocked). AvailableMemory and
//     RetainedLimit, advisory limits read while operators grow, sync every
//     generation that drew since their last read, one after another without
//     freezing the balances, so they do not send raises to the locked path;
//     they are exact when no raise draws during the read.
//
// Slack is charged to used and aggregateUsed but not to
// recoveryCapacityUnused, which only floors own.

// recoverySlackFrozen marks a generation's recoverySlackLeft while a lowered
// cap leaves the CN above it; the low bits still hold the undrawn slack.
const recoverySlackFrozen = uint64(1) << 63

// drawRecoverySlack moves size bytes of g's slack to a recovery floor without
// b.mu. It fails when the slack is short or frozen.
func (g *ExecutionResourceGeneration) drawRecoverySlack(size uint64) bool {
	if g == nil || g.budget == nil {
		return false
	}
	for {
		left := g.recoverySlackLeft.Load()
		if left&recoverySlackFrozen != 0 || size > left {
			return false
		}
		if g.recoverySlackLeft.CompareAndSwap(left, left-size) {
			g.markRecoverySlackDrawn()
			return true
		}
	}
}

// markRecoverySlackDrawn lists g for the advisory readers' next sync, once
// per sync. The flag is set only together with the listing, and cleared only
// together with taking the list, both under recoverySlackDrawnMu; so a set
// flag means g is in the current list. The flag is checked after the draw's
// CAS and the reader syncs after taking the list, so a completed draw is
// either seen by a sync that already took g or listed for the next one.
func (g *ExecutionResourceGeneration) markRecoverySlackDrawn() {
	if g.recoverySlackDrawn.Load() {
		return
	}
	b := g.budget
	b.recoverySlackDrawnMu.Lock()
	if !g.recoverySlackDrawn.Load() {
		if b.recoverySlackDrawn == nil {
			b.recoverySlackDrawn = make(map[*ExecutionResourceGeneration]struct{})
		}
		b.recoverySlackDrawn[g] = struct{}{}
		g.recoverySlackDrawn.Store(true)
	}
	b.recoverySlackDrawnMu.Unlock()
}

// acquireRecoveryCapacityInSteps admits size more bytes of recovery floor. It
// draws on g's recovery slack first. When the slack falls short, it admits
// the shortfall plus step more bytes of slack if the ledger admits both as it
// stands; otherwise it admits size exactly, as acquireRecoveryCapacity does.
func (g *ExecutionResourceGeneration) acquireRecoveryCapacityInSteps(size, step uint64) error {
	if size == 0 {
		return nil
	}
	if g == nil || g.budget == nil {
		return g.acquireRecoveryCapacity(size)
	}
	b := g.budget
	b.mu.Lock()
	// While usage is above a lowered CN cap, every new reservation fails
	// until releases bring it back (UpdateAggregateCap); the exact path
	// below applies that, leaving the slack to acquireMemoryLocked.
	if !b.closed && !g.closed && b.aggregateUsed <= b.aggregateCap {
		g.recoverySlackLeft.And(^recoverySlackFrozen)
		for {
			left := g.recoverySlackLeft.Load()
			if size <= left {
				if !g.recoverySlackLeft.CompareAndSwap(left, left-size) {
					continue
				}
				g.syncRecoverySlackLocked()
				b.mu.Unlock()
				return nil
			}
			need := size - left
			// The balance never holds more than one step, so a step below
			// recoverySlackFrozen keeps the frozen bit free.
			if step == 0 || step >= recoverySlackFrozen || need > math.MaxUint64-step ||
				!g.memoryAdmitsWithoutRefreshLocked(need+step) {
				break
			}
			if !g.recoverySlackLeft.CompareAndSwap(left, 0) {
				continue
			}
			g.syncRecoverySlackLocked()
			charged := need + step
			b.aggregateUsed += charged
			g.used += charged
			g.recoveryCapacityUnused += need
			b.recoveryCapacityUnused += need
			g.depositRecoverySlackLocked(step)
			g.reserveCount++
			if used := g.committedLocked(); used > g.peakUsed {
				g.peakUsed = used
			}
			b.mu.Unlock()
			observeExecutionResourceBudget("memory", "reserve", "query", charged)
			observeExecutionResourceBudget("memory", "reserve", "cn", charged)
			observeExecutionResourceBudget("recovery_memory", "reserve", "query", charged)
			observeExecutionResourceBudget("recovery_memory", "reserve", "cn", charged)
			return nil
		}
	}
	b.mu.Unlock()
	return g.acquireRecoveryCapacity(size)
}

// memoryFitsLocked reports whether size passes the memory-sample, CN and query
// checks of acquireMemoryLocked as the ledger stands. b.mu must be held.
func (g *ExecutionResourceGeneration) memoryFitsLocked(size uint64) bool {
	b := g.budget
	if headroom, measured, _ := b.physicalGrowthHeadroomLocked(); measured && size > headroom {
		return false
	}
	return b.aggregateUsed <= b.aggregateCap && size <= b.aggregateCap-b.aggregateUsed &&
		g.used <= g.cap && size <= g.cap-g.used
}

// memoryAdmitsWithoutRefreshLocked reports whether size fits from the cached
// CN cap and memory sample, without refreshing either and without releasing
// slack. b.mu must be held.
func (g *ExecutionResourceGeneration) memoryAdmitsWithoutRefreshLocked(size uint64) bool {
	b := g.budget
	if b.memoryHeadroomRefreshNeededLocked() {
		return false
	}
	if _, _, _, cached, err := b.aggregateCapRefreshDecisionLocked(false, 0); !cached || err != nil {
		return false
	}
	return g.memoryFitsLocked(size)
}

// syncRecoverySlackLocked moves the bytes drawn from g's slack since the last
// sync from the ledger's slack to g's floors. They stay charged, and now
// count as used. b.mu must be held.
func (g *ExecutionResourceGeneration) syncRecoverySlackLocked() {
	if g.recoverySlack == 0 {
		return
	}
	b := g.budget
	left := g.recoverySlackLeft.Load() &^ recoverySlackFrozen
	drawn := g.recoverySlack - left
	if drawn == 0 {
		return
	}
	g.recoverySlack = left
	b.recoverySlack -= drawn
	g.recoveryCapacityUnused += drawn
	b.recoveryCapacityUnused += drawn
	if left == 0 {
		// Every draw that drained the balance is in drawn: none can follow.
		delete(b.recoverySlackOwners, g)
		g.forgetRecoverySlackDrawn()
	}
	if used := g.committedLocked(); used > g.peakUsed {
		g.peakUsed = used
	}
}

// syncRecoverySlackLocked syncs every generation that drew without the lock
// since the last such sync, one after another, for the advisory readers
// AvailableMemory and RetainedLimit: exact when no raise draws meanwhile, and
// otherwise missing at most the draws made during the read. Generations that
// did not draw cost nothing, so idle queries holding slack do not slow every
// reader of the CN. b.mu must be held.
func (b *ExecutionResourceBudget) syncRecoverySlackLocked() {
	b.recoverySlackDrawnMu.Lock()
	drawn := b.recoverySlackDrawn
	b.recoverySlackDrawn = nil
	for g := range drawn {
		g.recoverySlackDrawn.Store(false)
	}
	b.recoverySlackDrawnMu.Unlock()
	for g := range drawn {
		g.syncRecoverySlackLocked()
	}
}

// forgetRecoverySlackDrawn unlists g once no draw of it can be missing from
// the ledger: its slack was released, or a sync found it drained. Without
// this, a generation whose owner never closes it would stay listed until the
// next advisory read.
func (g *ExecutionResourceGeneration) forgetRecoverySlackDrawn() {
	b := g.budget
	b.recoverySlackDrawnMu.Lock()
	delete(b.recoverySlackDrawn, g)
	g.recoverySlackDrawn.Store(false)
	b.recoverySlackDrawnMu.Unlock()
}

// syncAllRecoverySlackLocked syncs every generation holding slack at one
// instant, for the CN-wide readers: syncing them one after another while
// others draw would sum balances read at different times. It freezes every
// balance first, so none changes during the syncs, then unfreezes them unless
// a lowered cap holds them. A raise that meets a balance frozen here takes
// the locked path. b.mu must be held.
func (b *ExecutionResourceBudget) syncAllRecoverySlackLocked() {
	if len(b.recoverySlackOwners) == 0 {
		return
	}
	owners := make([]*ExecutionResourceGeneration, 0, len(b.recoverySlackOwners))
	for g := range b.recoverySlackOwners {
		g.recoverySlackLeft.Or(recoverySlackFrozen)
		owners = append(owners, g)
	}
	for _, g := range owners {
		g.syncRecoverySlackLocked()
	}
	if b.aggregateUsed > b.aggregateCap {
		return
	}
	for _, g := range owners {
		g.recoverySlackLeft.And(^recoverySlackFrozen)
	}
}

// depositRecoverySlackLocked records size bytes, already charged to g, as
// slack. g's slack must be synced and not frozen. b.mu must be held.
func (g *ExecutionResourceGeneration) depositRecoverySlackLocked(size uint64) {
	if size == 0 {
		return
	}
	b := g.budget
	if b.recoverySlackOwners == nil {
		b.recoverySlackOwners = make(map[*ExecutionResourceGeneration]struct{})
	}
	b.recoverySlackOwners[g] = struct{}{}
	g.recoverySlack += size
	b.recoverySlack += size
	g.recoverySlackLeft.Add(size)
}

// releaseRecoverySlackLocked moves what was drawn from g's slack to its
// floors and returns the rest to the budget. b.mu must be held.
func (g *ExecutionResourceGeneration) releaseRecoverySlackLocked() {
	granted := g.recoverySlack
	if granted == 0 {
		g.forgetRecoverySlackDrawn()
		return
	}
	b := g.budget
	left := g.recoverySlackLeft.Swap(0) &^ recoverySlackFrozen
	drawn := granted - left
	g.recoverySlack = 0
	b.recoverySlack -= granted
	g.recoveryCapacityUnused += drawn
	b.recoveryCapacityUnused += drawn
	g.used -= left
	b.aggregateUsed -= left
	delete(b.recoverySlackOwners, g)
	// Draws after the swap fail, and those before it are in drawn.
	g.forgetRecoverySlackDrawn()
	if used := g.committedLocked(); used > g.peakUsed {
		g.peakUsed = used
	}
	if left == 0 {
		return
	}
	g.releaseCount++
	observeExecutionResourceBudget("recovery_memory", "release", "query", left)
	observeExecutionResourceBudget("recovery_memory", "release", "cn", left)
	observeExecutionResourceBudget("memory", "release", "query", left)
	observeExecutionResourceBudget("memory", "release", "cn", left)
}

// releaseRecoverySlack returns all of g's slack to the budget.
func (g *ExecutionResourceGeneration) releaseRecoverySlack() {
	b := g.budget
	b.mu.Lock()
	g.releaseRecoverySlackLocked()
	b.mu.Unlock()
}

// reclaimRecoverySlackLocked releases the slack of every generation. b.mu must
// be held.
func (b *ExecutionResourceBudget) reclaimRecoverySlackLocked() {
	for g := range b.recoverySlackOwners {
		g.releaseRecoverySlackLocked()
	}
}

// holdRecoverySlackAboveCapLocked freezes every generation's slack when a
// lowered cap leaves the CN above it, so no lock-free draw succeeds after the
// cap changed; the locked path checks the cap and unfreezes it. Generations
// without slack need nothing: they can only gain slack on the locked path.
// b.mu must be held.
func (b *ExecutionResourceBudget) holdRecoverySlackAboveCapLocked() {
	if b.aggregateUsed <= b.aggregateCap {
		return
	}
	for g := range b.recoverySlackOwners {
		g.recoverySlackLeft.Or(recoverySlackFrozen)
	}
}

// committedLocked returns the bytes charged to g less its recovery slack. g's
// slack must be synced for an exact answer. b.mu must be held.
func (g *ExecutionResourceGeneration) committedLocked() uint64 {
	return g.used - g.recoverySlack
}

// committedLocked returns the bytes charged to the CN less all recovery
// slack. Every generation's slack must be synced for an exact answer. b.mu
// must be held.
func (b *ExecutionResourceBudget) committedLocked() uint64 {
	return b.aggregateUsed - b.recoverySlack
}
