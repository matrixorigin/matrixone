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

package service

import (
	"sync"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
)

type lazyCatalogAllowedAccounts struct {
	// A stream only adds accounts. Readers keep their cutoff while a writer
	// adds new IDs to the shared set; no activation copies earlier entries.
	firstSeen *sync.Map // account ID -> first membership version
	version   uint64
}

func newLazyCatalogAllowedAccounts(accountIDs ...uint32) *lazyCatalogAllowedAccounts {
	return (*lazyCatalogAllowedAccounts)(nil).with(accountIDs...)
}

// Writers are serialized by Session.mu; old views may still be filtering rows.
func (s *lazyCatalogAllowedAccounts) with(ids ...uint32) *lazyCatalogAllowedAccounts {
	if s == nil {
		s = &lazyCatalogAllowedAccounts{firstSeen: new(sync.Map)}
	}
	next := s.version + 1
	added := false
	for _, id := range ids {
		if _, loaded := s.firstSeen.LoadOrStore(id, next); !loaded {
			added = true
		}
	}
	if added {
		return &lazyCatalogAllowedAccounts{firstSeen: s.firstSeen, version: next}
	}
	return s
}

func (s *lazyCatalogAllowedAccounts) contains(accountID uint32) bool {
	if s == nil {
		return false
	}
	version, ok := s.firstSeen.Load(accountID)
	return ok && version.(uint64) <= s.version
}

// lazyCatalogFilterState keeps the per-session tenant filter state for the three
// catalog system tables. The whole struct is guarded by Session.mu.
type lazyCatalogFilterState struct {
	enabled bool

	// activeAccounts are already allowed in steady-state push.
	activeAccounts *lazyCatalogAllowedAccounts
	// activatingSeqByAccount rejects superseded activation attempts.
	activatingSeqByAccount map[uint32]uint64
}

func (s *lazyCatalogFilterState) configure(initialActiveAccounts []uint32) {
	s.enabled = true
	s.activeAccounts = s.activeAccounts.with(initialActiveAccounts...)
}

// beginActivation records that an activation is in progress for the given
// account with the given seq. Returns false if the session is not in lazy
// catalog mode.
func (s *lazyCatalogFilterState) beginActivation(accountID uint32, seq uint64) bool {
	if !s.enabled {
		return false
	}
	if s.activatingSeqByAccount == nil {
		s.activatingSeqByAccount = make(map[uint32]uint64)
	}
	s.activatingSeqByAccount[accountID] = seq
	return true
}

// completeActivation finalises an activation: verifies the seq still matches,
// adds the account to activeAccounts, and removes the pending entry. Returns
// false if a newer seq has superseded this one (stale activation).
func (s *lazyCatalogFilterState) completeActivation(accountID uint32, seq uint64) bool {
	if !s.enabled {
		return false
	}
	current, ok := s.activatingSeqByAccount[accountID]
	if !ok || current != seq {
		return false
	}
	delete(s.activatingSeqByAccount, accountID)
	s.activeAccounts = s.activeAccounts.with(accountID)
	return true
}

func (s *lazyCatalogFilterState) abortActivation(accountID uint32, seq uint64) bool {
	if !s.enabled {
		return false
	}
	current, ok := s.activatingSeqByAccount[accountID]
	if !ok || current != seq {
		return false
	}
	delete(s.activatingSeqByAccount, accountID)
	return true
}

func (ss *Session) configureLazyCatalogSubscription(req *logtail.SubscribeRequest) error {
	if !isLazyCatalogSubscribe(req) {
		return nil
	}
	if !isLazyCatalogTableID(req.GetTable()) {
		return moerr.NewNotSupportedNoCtxf(
			"lazy catalog subscribe only supports mo_database/mo_tables/mo_columns, got %v",
			req.GetTable(),
		)
	}

	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.lazyCatalog.configure(req.GetInitialActiveAccounts())
	return nil
}

func (ss *Session) snapshotLazyCatalogActiveAccountsForFilter() (*lazyCatalogAllowedAccounts, bool) {
	ss.mu.RLock()
	defer ss.mu.RUnlock()

	if !ss.lazyCatalog.enabled {
		return nil, false
	}
	return ss.lazyCatalog.activeAccounts, true
}

func (ss *Session) lazyCatalogSubscribeAccountsForFilter(
	req *logtail.SubscribeRequest,
) (*lazyCatalogAllowedAccounts, bool) {
	if !isLazyCatalogSubscribe(req) {
		return nil, false
	}
	return ss.snapshotLazyCatalogActiveAccountsForFilter()
}

func (ss *Session) beginLazyCatalogActivation(accountID uint32, seq uint64) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.lazyCatalog.beginActivation(accountID, seq)
}

func (ss *Session) completeLazyCatalogActivation(accountID uint32, seq uint64) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.lazyCatalog.completeActivation(accountID, seq)
}

func (ss *Session) abortLazyCatalogActivation(accountID uint32, seq uint64) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.lazyCatalog.abortActivation(accountID, seq)
}

func (ss *Session) prepareLazyCatalogPublishWrapsFromIndex(
	wraps []wrapLogtail,
	firstLazyIndex int,
	windows activationWindows,
) ([]wrapLogtail, func(), error) {
	// Hot path fast path: non-catalog events should return before taking locks or
	// cloning account state.
	if firstLazyIndex < 0 {
		return wraps, nil, nil
	}

	allowedAccounts, ok := ss.snapshotLazyCatalogActiveAccountsForFilter()
	if !ok {
		return wraps, nil, nil
	}
	return rewriteLazyCatalogPublishWraps(wraps, firstLazyIndex, allowedAccounts, windows)
}

// rewriteLazyCatalogPublishWraps assumes firstLazyIndex already points at the
// first lazy-catalog table in wraps, so the caller can keep the hot-path scan
// outside the rewrite loop.
func rewriteLazyCatalogPublishWraps(
	wraps []wrapLogtail,
	firstLazyIndex int,
	allowedAccounts *lazyCatalogAllowedAccounts,
	windows activationWindows,
) ([]wrapLogtail, func(), error) {
	var filtered []wrapLogtail
	var closeCBs []func()
	for idx := firstLazyIndex; idx < len(wraps); idx++ {
		wrap := wraps[idx]
		if !isLazyCatalogTableID(wrap.tail.Table) {
			if filtered != nil {
				filtered = append(filtered, wrap)
			}
			continue
		}

		filteredTail, changed, closeCB, err := filterLazyCatalogPublishRowsInTail(wrap.tail, allowedAccounts, windows)
		if err != nil {
			closeCallbacks(closeCB)
			closeCallbacks(closeCBs...)
			return nil, nil, err
		}
		if closeCB != nil {
			closeCBs = append(closeCBs, closeCB)
		}
		if filtered == nil {
			if !changed {
				continue
			}
			filtered = make([]wrapLogtail, 0, len(wraps))
			filtered = append(filtered, wraps[:idx]...)
		}
		if isEmptyLogtail(filteredTail) {
			continue
		}
		filtered = append(filtered, wrapLogtail{id: wrap.id, tail: filteredTail})
	}
	if filtered == nil {
		return wraps, nil, nil
	}
	return filtered, composeCloseCallback(closeCBs...), nil
}

// --- lazy catalog scope helpers ---

func isLazyCatalogTableID(table *api.TableID) bool {
	return table != nil && catalog.IsLazyCatalogTableID(table.TbId)
}

func isLazyCatalogSubscribe(req *logtail.SubscribeRequest) bool {
	return req != nil && req.GetLazyCatalog()
}

func isEmptyLogtail(tail logtail.TableLogtail) bool {
	return tail.CkpLocation == "" && len(tail.Commands) == 0
}
