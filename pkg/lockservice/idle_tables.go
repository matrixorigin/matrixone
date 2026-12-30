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
// the owner does. Each use of such a table is a use at the owner too.
const (
	idleSweepInterval  = 20 * time.Second
	idleSweepsRemote   = 2
	idleSweepsLocal    = 5
	idleTableBatchSize = 256
)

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
func (l *lockTableAllocator) releaseLockTables(
	b *serviceBinds,
	tables []pb.LockTable,
	defChangedAt timestamp.Timestamp,
) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b.Lock()
	defer b.Unlock()
	if l.mu.services[b.serviceID] != b {
		return
	}
	if l.mu.forgottenDefChange.Less(defChangedAt) {
		l.mu.forgottenDefChange = defChangedAt
	}
	for _, table := range tables {
		old, ok := l.mu.lockTables[table.Group][table.Table]
		if !ok || !old.Valid || old.Changed(table) || old.ServiceID != b.serviceID ||
			l.waitForBindCommit(old) != nil {
			continue
		}
		delete(l.mu.lockTables[table.Group], table.Table)
		delete(b.groupTables[table.Group], table.Table)
		l.mu.nextVersion = max(l.mu.nextVersion, old.Version+1)
	}
}

func (l *lockTableAllocator) getForgottenDefChange() timestamp.Timestamp {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.mu.forgottenDefChange
}
