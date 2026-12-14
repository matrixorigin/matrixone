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

package disttae

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

type catalogReadyState int

const (
	accountInactive catalogReadyState = iota
	accountCatchingUp
	accountReadyDraining
	accountReady
	accountEvicting
	accountEvicted
	accountRebuilding
	accountResubscribing
)

func (state catalogReadyState) filtersIdleUpdates() bool {
	switch state {
	case accountEvicting, accountEvicted, accountRebuilding, accountResubscribing:
		return true
	default:
		return false
	}
}

// setStateLocked maintains the stream's fast-path count only at filter boundaries.
func (s *lazyCatalogCNState) setStateLocked(entry *accountCatalogEntry, state catalogReadyState) {
	if p := s.idle; p != nil && p.evict && entry.state.filtersIdleUpdates() != state.filtersIdleUpdates() {
		if state.filtersIdleUpdates() {
			p.filteredAccounts.Add(1)
		} else {
			p.filteredAccounts.Add(-1)
		}
	}
	entry.state = state
}

type accountCatalogEntry struct {
	state   catalogReadyState
	readyTS timestamp.Timestamp
}

type activationResponseKey struct {
	accountID uint32
	seq       uint64
}

type activationQueue struct {
	apply  []func()
	bytes  int
	cancel context.CancelCauseFunc
	full   bool
}

func (q *activationQueue) count() int {
	if q == nil {
		return 0
	}
	return len(q.apply)
}

// lazyCatalogCNState holds per-account catalog readiness state for a CN.
// All fields are guarded by mu unless noted otherwise.
type lazyCatalogCNState struct {
	mu   sync.RWMutex
	idle *catalogIdlePolicy

	enabled atomic.Bool

	accounts map[uint32]*accountCatalogEntry

	// pendingSeq maps accountID → seq for in-flight activation requests.
	pendingSeq map[uint32]uint64

	// accountDCA holds delayed cache-apply closures for accounts in
	// catching_up state. Flushed after full replay.
	accountDCA map[uint32]*activationQueue
	dcaBytes   int

	// wantedAccounts records which accounts were ready before a reconnect,
	// so the reconnect subscribe can restore them in one batch.
	wantedAccounts map[uint32]struct{}

	// pendingActivationResponses delivers activation responses from the
	// receive loop to the waiting ActivateTenantCatalog caller.
	pendingActivationResponses map[activationResponseKey]chan *logtail.ActivateAccountForCatalogResponse

	// seqCounter allocates monotonically increasing seq values.
	seqCounter atomic.Uint64

	// catchingUpCount is a fast-path counter. Positive means at least one
	// account is in catching_up state, so consumeEntry should check
	// per-account DCA. It is updated while holding mu, then published through
	// the atomic for cheap read-side checks.
	catchingUpCount atomic.Int32

	// inflightActivations prevents duplicate concurrent activations for the
	// same account. Maps accountID → *inflightActivation.
	inflightActivations sync.Map

	// activationHistory keeps a bounded recent history of structured
	// activation/startup/reconnect events for debug introspection.
	activationHistory []DebugCatalogActivationEvent
}

type inflightActivation struct {
	done chan struct{}
	err  error
}

// Claim cold activation atomically with the idle policy's subscription owner.
// A nil flight means the caller must join that policy instead.
func (s *lazyCatalogCNState) joinColdActivation(id uint32) (*inflightActivation, bool) {
	if p := s.idle; p != nil && p.evict {
		s.mu.Lock()
		defer s.mu.Unlock()
		if flight, ok := s.inflightActivations.Load(id); ok {
			return flight.(*inflightActivation), true
		}
		if s.needsIdleRecoveryLocked(id) {
			return nil, false
		}
	}
	actual, loaded := s.inflightActivations.LoadOrStore(id, &inflightActivation{done: make(chan struct{})})
	return actual.(*inflightActivation), loaded
}

func newLazyCatalogCNState() *lazyCatalogCNState {
	return &lazyCatalogCNState{
		accounts:                   make(map[uint32]*accountCatalogEntry),
		pendingSeq:                 make(map[uint32]uint64),
		accountDCA:                 make(map[uint32]*activationQueue),
		wantedAccounts:             make(map[uint32]struct{}),
		pendingActivationResponses: make(map[activationResponseKey]chan *logtail.ActivateAccountForCatalogResponse),
	}
}

func (s *lazyCatalogCNState) enable() {
	s.enabled.Store(true)
}

func (s *lazyCatalogCNState) isEnabled() bool {
	return s.enabled.Load()
}

func (s *lazyCatalogCNState) isAccountReady(accountID uint32) bool {
	if !s.enabled.Load() {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.accounts[accountID]
	return ok && e.state == accountReady
}

func (s *lazyCatalogCNState) getAccountReadyTS(accountID uint32) (timestamp.Timestamp, bool) {
	if !s.enabled.Load() {
		return timestamp.Timestamp{}, true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.accounts[accountID]
	if !ok || e.state != accountReady {
		return timestamp.Timestamp{}, false
	}
	return e.readyTS, true
}

// beginCatchingUp publishes the attempt and its reconnect waiter atomically.
// The caller should only call this under singleflight protection.
func (s *lazyCatalogCNState) beginCatchingUp(accountID uint32, cancel context.CancelCauseFunc) (uint64, chan *logtail.ActivateAccountForCatalogResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()

	seq := s.seqCounter.Add(1)
	entry := s.getOrCreateEntry(accountID)
	if entry.state != accountCatchingUp {
		s.catchingUpCount.Add(1)
	}
	s.setStateLocked(entry, accountCatchingUp)
	entry.readyTS = timestamp.Timestamp{}
	s.pendingSeq[accountID] = seq
	s.releaseAccountDCALocked(accountID)
	s.accountDCA[accountID] = &activationQueue{cancel: cancel}
	response := make(chan *logtail.ActivateAccountForCatalogResponse, 1)
	s.pendingActivationResponses[activationResponseKey{accountID: accountID, seq: seq}] = response
	return seq, response
}

// getOrCreateEntry returns the existing entry or creates and stores a new one.
// Must be called with mu held.
func (s *lazyCatalogCNState) getOrCreateEntry(accountID uint32) *accountCatalogEntry {
	e := s.accounts[accountID]
	if e == nil {
		e = &accountCatalogEntry{}
		s.accounts[accountID] = e
	}
	return e
}

// setAccountReady transitions the account to ready, sets its readyTS, and
// records it in wantedAccounts for reconnect survival. Startup/reconnect use
// this directly because they do not rely on per-account DCA.
func (s *lazyCatalogCNState) setAccountReady(accountID uint32, readyTS timestamp.Timestamp) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.getOrCreateEntry(accountID)
	if e.state == accountCatchingUp {
		s.catchingUpCount.Add(-1)
	}
	s.setStateLocked(e, accountReady)
	e.readyTS = readyTS
	delete(s.pendingSeq, accountID)
	s.wantedAccounts[accountID] = struct{}{}
	s.idleReadyLocked(accountID)
}

func (s *lazyCatalogCNState) releaseAccountDCALocked(id uint32) {
	if q := s.accountDCA[id]; q != nil {
		s.dcaBytes -= q.bytes
		delete(s.accountDCA, id)
	}
}

func (s *lazyCatalogCNState) remainingDCABytesLocked() int {
	room := idleTotalBytes - s.dcaBytes
	if s.idle != nil {
		room -= s.idle.bytes
	}
	return room
}

// Reserve before detaching the wire payload; never copy it under the shared
// state lock. Only the receiving goroutine appends deltas.
func (s *lazyCatalogCNState) delayAccountCacheApply(accountID uint32, size int, detach func() func()) bool {
	s.mu.Lock()
	e, q := s.accounts[accountID], s.accountDCA[accountID]
	if e == nil || e.state != accountCatchingUp || q == nil {
		s.mu.Unlock()
		return false
	}
	if q.full || size > min(idleAttemptBytes-q.bytes, s.remainingDCABytesLocked()) {
		if !q.full {
			q.full = true
			s.dcaBytes -= q.bytes
			q.apply, q.bytes = nil, 0
			if q.cancel != nil {
				q.cancel(errActivationDCAFull)
			}
		}
		s.mu.Unlock()
		return true
	}
	q.bytes += size
	s.dcaBytes += size
	s.mu.Unlock()
	f := detach()
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.state == accountReady || e.state == accountReadyDraining {
		// The ordinary apply takes catalogCacheMu after the detached prefix.
		return false
	}
	if s.accountDCA[accountID] == q && !q.full {
		q.apply = append(q.apply, f)
	}
	return true
}

// beginAccountReadyTransition detaches any delayed cache-apply closures and
// moves the account out of catching_up, but does not publish readyTS yet. The
// caller must finish the transition under catalogCacheMu after the detached
// closures have run.
func (s *lazyCatalogCNState) beginAccountReadyTransition(accountID uint32, seq uint64) ([]func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.accounts[accountID]
	q := s.accountDCA[accountID]
	if current, ok := s.pendingSeq[accountID]; !ok || current != seq || e == nil || e.state != accountCatchingUp || q == nil || q.full {
		return nil, false
	}
	s.catchingUpCount.Add(-1)
	s.setStateLocked(e, accountReadyDraining)

	fns := q.apply
	q.apply = nil
	return fns, true
}

func (s *lazyCatalogCNState) finishAccountReady(accountID uint32, seq uint64, readyTS timestamp.Timestamp) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.accounts[accountID]
	if current, ok := s.pendingSeq[accountID]; !ok || current != seq || e == nil || e.state != accountReadyDraining {
		return false
	}
	s.setStateLocked(e, accountReady)
	e.readyTS = readyTS
	s.releaseAccountDCALocked(accountID)
	delete(s.pendingSeq, accountID)
	s.wantedAccounts[accountID] = struct{}{}
	s.idleReadyLocked(accountID)
	return true
}

// Delayed writes have been purged. Change their routing between complete
// frames, so no delta can miss both the cold DCA and the idle write fence.
func (s *lazyCatalogCNState) cleanupFailedActivation(accountID uint32, seq uint64) bool {
	if p := s.idle; p != nil && p.evict {
		p.frame.Lock()
		defer p.frame.Unlock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	current, ok := s.pendingSeq[accountID]
	if !ok || current != seq {
		return false
	}

	delete(s.pendingSeq, accountID)
	delete(s.pendingActivationResponses, activationResponseKey{accountID: accountID, seq: seq})
	s.releaseAccountDCALocked(accountID)

	e := s.accounts[accountID]
	if e != nil && (e.state == accountCatchingUp || e.state == accountReadyDraining) {
		if e.state == accountCatchingUp {
			s.catchingUpCount.Add(-1)
		}
		state := accountInactive
		if p := s.idle; p != nil && p.evict {
			state = accountResubscribing // Unconfirmed: suppress pushes, retry cold.
			if !e.readyTS.IsEmpty() {
				state = accountEvicted // This stream's PartitionState already has the history.
			}
		}
		s.setStateLocked(e, state)
	}
	return true
}

// snapshotWantedAccounts returns a copy of the wantedAccounts set, suitable
// for passing to subSysTables during reconnect.
func (s *lazyCatalogCNState) snapshotWantedAccounts() []uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]uint32, 0, len(s.wantedAccounts))
	for id := range s.wantedAccounts {
		result = append(result, id)
	}
	return result
}

// resetAllStates clears transport readiness but retains wanted accounts,
// including when another reconnect fails before replay can restore them.
func (s *lazyCatalogCNState) resetAllStates() {
	if s.idle != nil {
		s.idle.frame.Lock()
		defer s.idle.frame.Unlock()
	}
	s.mu.Lock()
	s.resetIdleStreamLocked()
	pendingResponses := make([]chan *logtail.ActivateAccountForCatalogResponse, 0, len(s.pendingActivationResponses))
	for _, ch := range s.pendingActivationResponses {
		pendingResponses = append(pendingResponses, ch)
	}

	s.accounts = make(map[uint32]*accountCatalogEntry)
	s.pendingSeq = make(map[uint32]uint64)
	for _, q := range s.accountDCA {
		if q.cancel != nil {
			q.cancel(errActivationInterruptedByReconnect)
		}
	}
	s.accountDCA = make(map[uint32]*activationQueue)
	s.dcaBytes = 0
	s.pendingActivationResponses = make(map[activationResponseKey]chan *logtail.ActivateAccountForCatalogResponse)
	s.catchingUpCount.Store(0)
	// Do NOT reassign inflightActivations here. sync.Map must not be
	// overwritten after first use (data race with concurrent LoadOrStore).
	// The CN-owned activation keeps its entry across retries and removes it on exit.
	s.mu.Unlock()

	for _, ch := range pendingResponses {
		select {
		case ch <- nil:
		default:
		}
	}
}

func (s *lazyCatalogCNState) hasPendingActivationResponse(accountID uint32, seq uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.idle != nil {
		if r := s.idle.intents[accountID]; r != nil && seq != 0 && r.subSeq == seq {
			return true
		}
	}
	_, pending := s.pendingActivationResponses[activationResponseKey{accountID: accountID, seq: seq}]
	return pending && s.pendingSeq[accountID] == seq
}

// deliverActivationResponse sends the activation response to the waiting
// caller. Returns false if no caller is waiting.
func (s *lazyCatalogCNState) deliverActivationResponse(resp *logtail.ActivateAccountForCatalogResponse) bool {
	key := activationResponseKey{accountID: resp.GetAccountId(), seq: resp.GetSeq()}
	s.mu.Lock()
	if s.idle != nil {
		if r := s.idle.intents[key.accountID]; r != nil && key.seq != 0 && r.subSeq == key.seq {
			if resp.Failure != nil {
				r.subSeq, r.subErr = 0, activationPullError(resp)
				s.idle.notifyLocked()
				s.mu.Unlock()
				return true
			}
			// The receive loop has applied TN history only to PartitionState.
			// Subsequent deltas stay cache-silent until a complete local cut.
			r.subSeq, r.minCut = 0, *resp.TargetTs
			entry := s.getOrCreateEntry(key.accountID)
			s.setStateLocked(entry, accountEvicted)
			entry.readyTS = r.minCut // A later live intent must not rebuild before this subscription cut.
			s.idle.notifyLocked()
			s.mu.Unlock()
			return true
		}
	}
	ch, ok := s.pendingActivationResponses[key]
	if ok {
		delete(s.pendingActivationResponses, key)
		// Record the cut at delivery, even if cancellation wins the caller's
		// select. All three tails have been applied before the ACK comes here.
		if p := s.idle; p != nil && p.evict && s.pendingSeq[key.accountID] == key.seq && resp.TargetTs != nil {
			s.accounts[key.accountID].readyTS = *resp.TargetTs
		}
	}
	s.mu.Unlock()
	if !ok {
		return false
	}
	ch <- resp
	return true
}

func (s *lazyCatalogCNState) hasCatchingUp() bool {
	return s.catchingUpCount.Load() > 0
}

// shouldDelayCatalogCacheApplyEntry routes a pushed in-memory catalog entry by
// account. This intentionally relies on the current lazy-catalog assumption
// that pushed entry batches for the three catalog tables belong to a single
// account; subscribe snapshots are filtered separately on the TN side.
func (s *lazyCatalogCNState) shouldDelayCatalogCacheApplyEntry(
	entry api.Entry,
) (uint32, bool, error) {
	if !s.isEnabled() || !catalog.IsLazyCatalogTableID(entry.TableId) {
		return 0, false, nil
	}

	accountID, ok, err := catalog.LazyCatalogEntryAccountID(entry)
	if err != nil || !ok {
		return 0, false, err
	}
	return accountID, s.isAccountCatchingUp(accountID), nil
}

func (s *lazyCatalogCNState) isAccountCatchingUp(accountID uint32) bool {
	if s.catchingUpCount.Load() == 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry := s.accounts[accountID]
	return entry != nil && entry.state == accountCatchingUp
}
