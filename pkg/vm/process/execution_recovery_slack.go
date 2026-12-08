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
// which fits in the slack moves bytes from the slack to the floor under b.mu
// alone, and the floor itself stays exact.
//
// Slack never displaces required work:
//   - A generation holds at most one step of slack. It is admitted only when
//     the ledger admits it as it stands, without a refresh; otherwise the
//     raise is admitted exactly.
//   - acquireMemoryLocked, the one place memory is charged, releases all
//     slack before it would reject a request, in whichever order the slack
//     and the request arrived.
//   - A raise draws on slack only while the CN is within its cap, which a
//     lowered cap can leave it above. A draw adds no charged bytes, so the
//     memory sample, which bounds their growth, needs no new check.
//   - Closing a generation, or any of its recovery capacities, releases its
//     slack.
//   - The ledger's readers (Used, AggregateUsed, the snapshots, peak,
//     AvailableMemory and RetainedLimit) do not count slack.
//
// Slack is charged to used and aggregateUsed but not to
// recoveryCapacityUnused, which only floors own. All slack state is guarded
// by b.mu.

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
	// below applies that, after releasing the slack.
	if !b.closed && !g.closed && b.aggregateUsed <= b.aggregateCap {
		if size <= g.recoverySlack {
			g.drawRecoverySlackLocked(size)
			b.mu.Unlock()
			return nil
		}
		need := size - g.recoverySlack
		if step != 0 && need <= math.MaxUint64-step &&
			g.memoryAdmitsWithoutRefreshLocked(need+step) {
			charged := need + step
			g.drawRecoverySlackLocked(g.recoverySlack)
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

// drawRecoverySlackLocked moves size bytes of g's slack to a recovery floor.
// They stay charged, and now count as used. b.mu must be held.
func (g *ExecutionResourceGeneration) drawRecoverySlackLocked(size uint64) {
	if size == 0 {
		return
	}
	b := g.budget
	g.recoverySlack -= size
	b.recoverySlack -= size
	g.recoveryCapacityUnused += size
	b.recoveryCapacityUnused += size
	if g.recoverySlack == 0 {
		delete(b.recoverySlackOwners, g)
	}
	if used := g.committedLocked(); used > g.peakUsed {
		g.peakUsed = used
	}
}

// depositRecoverySlackLocked records size bytes, already charged to g, as
// slack. b.mu must be held.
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
}

// releaseRecoverySlackLocked returns all of g's slack to the budget. b.mu must
// be held.
func (g *ExecutionResourceGeneration) releaseRecoverySlackLocked() {
	size := g.recoverySlack
	if size == 0 {
		return
	}
	b := g.budget
	g.recoverySlack = 0
	b.recoverySlack -= size
	g.used -= size
	b.aggregateUsed -= size
	g.releaseCount++
	delete(b.recoverySlackOwners, g)
	observeExecutionResourceBudget("recovery_memory", "release", "query", size)
	observeExecutionResourceBudget("recovery_memory", "release", "cn", size)
	observeExecutionResourceBudget("memory", "release", "query", size)
	observeExecutionResourceBudget("memory", "release", "cn", size)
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

// committedLocked returns the bytes charged to g less its recovery slack. b.mu
// must be held.
func (g *ExecutionResourceGeneration) committedLocked() uint64 {
	return g.used - g.recoverySlack
}

// committedLocked returns the bytes charged to the CN less all recovery
// slack. b.mu must be held.
func (b *ExecutionResourceBudget) committedLocked() uint64 {
	return b.aggregateUsed - b.recoverySlack
}
