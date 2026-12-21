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
// and four metric updates. A recovery capacity may instead hold optional
// recovery slack: bytes charged to its generation's query and CN ledger that
// no floor owns. A raise which fits in that slack moves bytes from the slack
// to the floor with one atomic operation on the recovery capacity, without
// b.mu, and the floor itself stays exact. b.mu is CN-wide: when every raise
// took it, the group workers of one statement queued on it (TPC-H Q18 at 32
// cores: 0.8 s of lock wait per statement).
//
// The ledger learns of draws lazily. slackLeft is what is left of a recovery
// capacity's slack; slackGranted, guarded by b.mu, is what the ledger still
// counts as its slack. Syncing a holder under b.mu moves the difference, the
// bytes drawn since the last sync, from slack to floor. Only the owner draws,
// under c.mu; everything else that changes slackLeft holds b.mu. A draw that
// races a sync is seen by the next sync, and a draw that races a release
// fails and takes the locked path.
//
// Slack never displaces required work:
//   - A recovery capacity admits at most one step of slack at a time, only
//     when the ledger admits it as it stands, without a refresh. A raise that
//     cannot admit it first uses the slack its generation's other recovery
//     capacities have not drawn, then is admitted exactly.
//   - acquireMemoryLocked, the one place memory is charged, releases all
//     slack before it would reject a request, in whichever order the slack
//     and the request arrived.
//   - Slack is admitted only while the CN is within its cap, and a cap
//     lowered below the CN's usage releases all of it. A draw adds no charged
//     bytes, so the memory sample, which bounds their growth, needs no new
//     check.
//   - Closing the budget or a generation releases the slack it holds;
//     closing or trimming a recovery capacity releases that capacity's.
//   - The ledger's readers do not count slack. Used, AggregateUsed and the
//     snapshots sync every holder first. AvailableMemory and RetainedLimit,
//     advisory limits read while operators grow, do not, so they may count
//     bytes drawn since a holder's last sync as slack: at most one step per
//     holder. Peak usage is raised at every sync; a draw whose bytes are
//     released before the next sync can lower it by the same bound.
//
// Slack is charged to used and aggregateUsed but not to
// recoveryCapacityUnused, which only floors own. The ledger's slack state is
// guarded by b.mu.

// drawRecoverySlack moves size bytes of c's slack to its floor without b.mu.
// c.mu must be held. It fails when the slack is short or was released.
func (c *ExecutionRecoveryCapacity) drawRecoverySlack(size uint64) bool {
	left := c.slackLeft.Load()
	return size <= left && c.slackLeft.CompareAndSwap(left, left-size)
}

// acquireRecoveryCapacityInSteps admits size more bytes of floor for c, whose
// mu the caller holds. It draws on c's recovery slack first. When the slack
// falls short, it admits the shortfall plus step more bytes of slack if the
// ledger admits both as it stands. Otherwise it moves the undrawn slack of
// g's other recovery capacities to c, as much as the raise needs: those bytes
// are already charged, so the raise needs no new admission, as when slack was
// held per generation. Only when all of g's slack falls short does it admit
// size exactly, as acquireRecoveryCapacity does.
func (g *ExecutionResourceGeneration) acquireRecoveryCapacityInSteps(
	c *ExecutionRecoveryCapacity,
	size, step uint64,
) error {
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
		left := c.slackLeft.Load()
		if size <= left {
			c.slackLeft.Store(left - size)
			g.syncRecoverySlackLocked(c)
			b.mu.Unlock()
			return nil
		}
		need := size - left
		if step != 0 && need <= math.MaxUint64-step &&
			g.memoryAdmitsWithoutRefreshLocked(need+step) {
			charged := need + step
			c.slackLeft.Store(0)
			g.syncRecoverySlackLocked(c)
			b.aggregateUsed += charged
			g.used += charged
			g.recoveryCapacityUnused += need
			b.recoveryCapacityUnused += need
			g.depositRecoverySlackLocked(c, step)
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
		g.gatherRecoverySlackLocked(c, need)
		if left = c.slackLeft.Load(); size <= left {
			c.slackLeft.Store(left - size)
			g.syncRecoverySlackLocked(c)
			b.mu.Unlock()
			return nil
		}
	}
	b.mu.Unlock()
	return g.acquireRecoveryCapacity(size)
}

// gatherRecoverySlackLocked moves up to need bytes of undrawn slack from g's
// other recovery capacities to c. The bytes stay slack, so the ledger's
// totals do not change. A holder's owner may draw concurrently; a draw that
// loses the race takes the locked path. c.mu and b.mu must be held.
func (g *ExecutionResourceGeneration) gatherRecoverySlackLocked(
	c *ExecutionRecoveryCapacity,
	need uint64,
) {
	for other := range g.recoverySlackHolders {
		if need == 0 {
			return
		}
		if other == c {
			continue
		}
		for {
			left := other.slackLeft.Load()
			take := min(left, need)
			if take == 0 {
				break
			}
			if !other.slackLeft.CompareAndSwap(left, left-take) {
				continue
			}
			// other's drawn-but-unsynced bytes, slackGranted-slackLeft, are
			// unchanged; only its undrawn part moves.
			other.slackGranted -= take
			if other.slackGranted == 0 {
				g.forgetRecoverySlackHolderLocked(other)
			}
			g.addRecoverySlackLocked(c, take)
			need -= take
			break
		}
	}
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

// syncRecoverySlackLocked moves the bytes c drew from its slack since the
// last sync from g's slack to g's floors. They stay charged, and now count as
// used. b.mu must be held.
func (g *ExecutionResourceGeneration) syncRecoverySlackLocked(c *ExecutionRecoveryCapacity) {
	left := c.slackLeft.Load()
	drawn := c.slackGranted - left
	if drawn == 0 {
		return
	}
	b := g.budget
	c.slackGranted = left
	g.recoverySlack -= drawn
	b.recoverySlack -= drawn
	g.recoveryCapacityUnused += drawn
	b.recoveryCapacityUnused += drawn
	if left == 0 {
		g.forgetRecoverySlackHolderLocked(c)
	}
	if used := g.committedLocked(); used > g.peakUsed {
		g.peakUsed = used
	}
}

// syncRecoverySlackLocked syncs every holder of recovery slack. b.mu must be
// held.
func (b *ExecutionResourceBudget) syncRecoverySlackLocked() {
	for g := range b.recoverySlackOwners {
		for c := range g.recoverySlackHolders {
			g.syncRecoverySlackLocked(c)
		}
	}
}

// depositRecoverySlackLocked records size bytes, already charged to g, as
// c's slack. b.mu must be held.
func (g *ExecutionResourceGeneration) depositRecoverySlackLocked(
	c *ExecutionRecoveryCapacity,
	size uint64,
) {
	if size == 0 {
		return
	}
	g.addRecoverySlackLocked(c, size)
	g.recoverySlack += size
	g.budget.recoverySlack += size
}

// addRecoverySlackLocked lists c as a holder of size more bytes of slack,
// which the caller accounts in the ledger. Only c's owner, under c.mu, or a
// holder of b.mu changes c's slack, and both are held here. b.mu must be held.
func (g *ExecutionResourceGeneration) addRecoverySlackLocked(
	c *ExecutionRecoveryCapacity,
	size uint64,
) {
	b := g.budget
	if b.recoverySlackOwners == nil {
		b.recoverySlackOwners = make(map[*ExecutionResourceGeneration]struct{})
	}
	if g.recoverySlackHolders == nil {
		g.recoverySlackHolders = make(map[*ExecutionRecoveryCapacity]struct{})
	}
	b.recoverySlackOwners[g] = struct{}{}
	g.recoverySlackHolders[c] = struct{}{}
	c.slackGranted += size
	c.slackLeft.Add(size)
}

// releaseRecoverySlackLocked moves what c drew to g's floors and returns the
// rest of c's slack to the budget. b.mu must be held.
func (g *ExecutionResourceGeneration) releaseRecoverySlackLocked(c *ExecutionRecoveryCapacity) {
	granted := c.slackGranted
	if granted == 0 {
		return
	}
	b := g.budget
	left := c.slackLeft.Swap(0)
	drawn := granted - left
	c.slackGranted = 0
	g.recoverySlack -= granted
	b.recoverySlack -= granted
	g.recoveryCapacityUnused += drawn
	b.recoveryCapacityUnused += drawn
	g.used -= left
	b.aggregateUsed -= left
	g.forgetRecoverySlackHolderLocked(c)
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

// releaseRecoverySlack returns c's slack to the budget.
func (g *ExecutionResourceGeneration) releaseRecoverySlack(c *ExecutionRecoveryCapacity) {
	b := g.budget
	b.mu.Lock()
	g.releaseRecoverySlackLocked(c)
	b.mu.Unlock()
}

// releaseAllRecoverySlackLocked returns the slack of every recovery capacity
// of g. b.mu must be held.
func (g *ExecutionResourceGeneration) releaseAllRecoverySlackLocked() {
	for c := range g.recoverySlackHolders {
		g.releaseRecoverySlackLocked(c)
	}
}

// reclaimRecoverySlackLocked releases the slack of every generation. b.mu must
// be held.
func (b *ExecutionResourceBudget) reclaimRecoverySlackLocked() {
	for g := range b.recoverySlackOwners {
		g.releaseAllRecoverySlackLocked()
	}
}

// reclaimRecoverySlackAboveCapLocked releases all slack when a lowered cap
// leaves the CN above it, so no raise draws on slack there. b.mu must be held.
func (b *ExecutionResourceBudget) reclaimRecoverySlackAboveCapLocked() {
	if b.aggregateUsed > b.aggregateCap {
		b.reclaimRecoverySlackLocked()
	}
}

// forgetRecoverySlackHolderLocked unlists c, which holds no slack any more.
// b.mu must be held.
func (g *ExecutionResourceGeneration) forgetRecoverySlackHolderLocked(c *ExecutionRecoveryCapacity) {
	delete(g.recoverySlackHolders, c)
	if len(g.recoverySlackHolders) == 0 {
		delete(g.budget.recoverySlackOwners, g)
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
