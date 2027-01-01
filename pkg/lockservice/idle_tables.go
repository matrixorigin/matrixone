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

package lockservice

import (
	"context"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

// Lock tables are only kept while they are in use. A lock service forgets the
// ones that nobody uses, and tells the allocator to forget its own as well. The
// next lock asks the allocator for a bind again.
//
// If the owner forgets a table and binds it again, the bind has a new version. A
// transaction on another service that still has the old one fails, as if the
// owner had lost its locks. So services forget the tables of others long before
// the owner does. Each use of such a table is a use at the owner too, but the
// owner does not know of a service that has the bind and did not use it yet. The
// allocator does, and keeps such a bind (recentRoutes).
const (
	idleSweepInterval  = 20 * time.Second
	idleSweepsRemote   = 2
	idleSweepsLocal    = 5
	idleTableBatchSize = 256

	// A service forgets a bind that it does not use before this time is over. It
	// is shorter than the owner waits after the last use, so that a bind that was
	// used is not kept.
	recentRouteTime = (idleSweepsRemote + 1) * idleSweepInterval
)

type routeKey struct {
	group uint32
	table uint64
}

// recentRoutes has the tables whose bind the allocator gave to a service that is
// not the owner in the last recentRouteTime. The maps are replaced instead of
// cleaned, so an entry can stay in memory for twice that time.
type recentRoutes struct {
	since    time.Time // when current was empty
	current  map[routeKey]time.Time
	previous map[routeKey]time.Time
}

func (r *recentRoutes) add(bind pb.LockTable, now time.Time) {
	r.expire(now)
	if r.current == nil {
		r.current = make(map[routeKey]time.Time)
	}
	r.current[routeKey{bind.Group, bind.Table}] = now
}

func (r *recentRoutes) has(bind pb.LockTable, now time.Time) bool {
	r.expire(now)
	key := routeKey{bind.Group, bind.Table}
	at, ok := r.current[key]
	if !ok {
		at, ok = r.previous[key]
	}
	return ok && now.Sub(at) < recentRouteTime
}

func (r *recentRoutes) expire(now time.Time) {
	switch age := now.Sub(r.since); {
	case age >= 2*recentRouteTime:
		r.current, r.previous, r.since = nil, nil, now
	case age >= recentRouteTime:
		r.current, r.previous, r.since = nil, r.current, now
	}
}

// idleSweeps counts the sweeps since a lock table was last looked up.
type idleSweeps struct {
	atomic.Uint32
}

func (i *idleSweeps) idle() *idleSweeps { return i }

// lockTableIdle returns nil for lock tables that are never forgotten.
func lockTableIdle(table lockTable) *idleSweeps {
	if v, ok := table.(interface{ idle() *idleSweeps }); ok {
		return v.idle()
	}
	return nil
}

// detachIdle removes a table that has not been looked up for some sweeps. As
// lookups reset the count under the same mutex, nobody has just found it.
func (m *lockTableHolders) detachIdle(bind pb.LockTable, sweeps uint32) lockTable {
	m.RLock()
	h := m.holders[bind.Group]
	m.RUnlock()
	if h == nil {
		return nil
	}
	h.Lock()
	defer h.Unlock()
	table := h.tables[bind.Table]
	if table == nil || !table.getBind().Equal(bind) || lockTableIdle(table).Load() < sweeps {
		return nil
	}
	delete(h.tables, bind.Table)
	m.version.Add(1)
	return table
}

func (k *lockTableKeeper) releaseIdleTables(ctx context.Context) {
	ticker := time.NewTicker(idleSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			k.sweepIdleTables(ctx)
		}
	}
}

func (k *lockTableKeeper) sweepIdleTables(ctx context.Context) {
	var allocatorID string
	if id := k.releaseTo.Load(); id != nil {
		allocatorID = *id
	}
	var remote []pb.LockTable
	var local []*localLockTable
	k.groupTables.iter(func(_ uint64, table lockTable) bool {
		idle := lockTableIdle(table)
		if idle == nil {
			return true
		}
		n := idle.Add(1)
		bind := table.getBind()
		if l, ok := table.(*localLockTable); !ok {
			if n >= idleSweepsRemote {
				remote = append(remote, bind)
			}
		} else if n >= idleSweepsLocal && allocatorID != "" && bind.AllocatorID == allocatorID {
			local = append(local, l)
		}
		return true
	})

	released := 0
	for len(remote) > 0 && ctx.Err() == nil {
		n := min(len(remote), idleTableBatchSize)
		released += k.service.forgetRemoteTables(remote[:n])
		remote = remote[n:]
	}
	for len(local) > 0 && ctx.Err() == nil {
		n := min(len(local), idleTableBatchSize)
		released += k.service.releaseLocalTables(ctx, k.client, local[:n])
		local = local[n:]
	}
	if released > 0 {
		k.service.logger.Info("idle lock tables released", zap.Int("count", released))
	}
}

// forgetRemoteTables removes routes to other services. The binds stay valid.
func (s *service) forgetRemoteTables(binds []pb.LockTable) int {
	removed := make([]lockTable, 0, len(binds))
	s.bindChangeMu.Lock()
	s.mu.RLock()
	for _, bind := range binds {
		if s.mu.remoteBindRefs[makeRemoteBindKey(bind)].refs > 0 {
			continue
		}
		if table := s.tableGroups.detachIdle(bind, idleSweepsRemote); table != nil {
			removed = append(removed, table)
		}
	}
	s.mu.RUnlock()
	s.bindChangeMu.Unlock()
	closeLockTables(removed, closeReasonIdle)
	return len(removed)
}

// releaseLocalTables gives binds of this service back to the allocator. A
// transaction that has or wants a lock has a reference to the table, so there
// are no locks or waiters in a table without references.
func (s *service) releaseLocalTables(ctx context.Context, client Client, tables []*localLockTable) int {
	// Nobody may ask for one of the binds while the allocator forgets it.
	done := make(chan struct{})
	var removed []lockTable
	var binds []pb.LockTable
	s.bindChangeMu.Lock()
	s.mu.Lock()
	if s.mu.status == pb.Status_ServiceLockEnable {
		for _, table := range tables {
			bind := table.getBind()
			if _, used := s.mu.lockTableRef[bind.Group][bind.Table]; used ||
				s.getAllocatingC(bind.Group, bind.Table, true) != nil ||
				s.tableGroups.detachIdle(bind, idleSweepsLocal) == nil {
				continue
			}
			if s.mu.allocating[bind.Group] == nil {
				s.mu.allocating[bind.Group] = make(map[uint64]chan struct{})
			}
			s.mu.allocating[bind.Group][bind.Table] = done
			removed = append(removed, table)
			binds = append(binds, bind)
		}
	}
	s.mu.Unlock()
	s.bindChangeMu.Unlock()
	if len(removed) == 0 {
		return 0
	}
	defer func() {
		s.mu.Lock()
		for _, bind := range binds {
			delete(s.mu.allocating[bind.Group], bind.Table)
		}
		s.mu.Unlock()
		close(done)
	}()

	var defChangedAt timestamp.Timestamp
	for _, table := range removed {
		l := table.(*localLockTable)
		l.mu.RLock()
		if at := l.mu.tableDefChangedAt; at != nil && defChangedAt.Less(*at) {
			defChangedAt = *at
		}
		l.mu.RUnlock()
	}
	s.observeForgottenDefChange(defChangedAt)
	closeLockTables(removed, closeReasonIdle)

	// If this fails, the allocator keeps the binds, or has already forgotten
	// them. Both are fine: the next lock gets the bind that is valid then.
	ctx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	observed := s.allocatorStateSnapshot()
	req := acquireRequest()
	defer releaseRequest(req)
	req.Method = pb.Method_KeepLockTableBind
	req.KeepLockTableBind.ServiceID = s.serviceID
	req.KeepLockTableBind.Status = pb.Status_ServiceLockEnable
	req.KeepLockTableBind.ObservedAllocatorID = observed.id
	req.KeepLockTableBind.ObservedAllocatorVersion = observed.version
	req.KeepLockTableBind.LockTables = binds
	req.KeepLockTableBind.TableDefChangedAt = defChangedAt
	resp, err := client.Send(ctx, req)
	if err != nil {
		s.logger.Warn("failed to release idle lock tables", zap.Error(err))
		return len(removed)
	}
	releaseResponse(resp)
	return len(removed)
}

// observeForgottenDefChange keeps the time of the last change of a definition
// among all forgotten tables. A new lock table does not know if its own
// definition is one of them, so it starts with this time. At worst, a statement
// that was compiled before it is compiled again.
func (s *service) observeForgottenDefChange(at timestamp.Timestamp) {
	for !at.IsEmpty() {
		old := s.forgottenDefChange.Load()
		if (old != nil && !old.Less(at)) || s.forgottenDefChange.CompareAndSwap(old, &at) {
			return
		}
	}
}

// releaseLockTables forgets binds that their service no longer uses. The
// version of a later bind of the same table must be higher, so that a delayed
// commit with the old one stays invalid.
//
// If another service got the bind just before, it can still send a lock with it.
// Such a bind is forgotten later by releaseDeferred, as its owner does not
// release it again, unless the owner gets it again first.
func (l *lockTableAllocator) releaseLockTables(
	b *serviceBinds,
	tables []pb.LockTable,
	defChangedAt timestamp.Timestamp,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.mu.services[b.serviceID] != b {
		return
	}
	if l.mu.forgottenDefChange.Less(defChangedAt) {
		l.mu.forgottenDefChange = defChangedAt
	}
	now := time.Now()
	for _, table := range tables {
		if table.ServiceID == b.serviceID && !l.releaseLocked(table, now) {
			if l.mu.deferredReleases == nil {
				l.mu.deferredReleases = make(map[routeKey]pb.LockTable)
			}
			l.mu.deferredReleases[routeKey{table.Group, table.Table}] = table
		}
	}
}

// releaseDeferred forgets the binds that releaseLockTables had to keep.
func (l *lockTableAllocator) releaseDeferred(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for key, table := range l.mu.deferredReleases {
		if l.releaseLocked(table, now) {
			delete(l.mu.deferredReleases, key)
		}
	}
}

// releaseLocked returns false if the bind has to be kept for now. There is
// nothing to do if it is no longer the bind of the table.
func (l *lockTableAllocator) releaseLocked(table pb.LockTable, now time.Time) bool {
	old, ok := l.mu.lockTables[table.Group][table.Table]
	b := l.mu.services[table.ServiceID]
	if !ok || !old.Valid || old.Changed(table) || b == nil {
		return true
	}
	if l.mu.recentRoutes.has(old, now) || l.waitForBindCommit(old) != nil {
		return false
	}
	deleteFromGroup(l.mu.lockTables, table)
	b.Lock()
	deleteFromGroup(b.groupTables, table)
	b.Unlock()
	l.mu.nextVersion = max(l.mu.nextVersion, old.Version+1)
	return true
}

func (l *lockTableAllocator) getForgottenDefChange() timestamp.Timestamp {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.mu.forgottenDefChange
}
