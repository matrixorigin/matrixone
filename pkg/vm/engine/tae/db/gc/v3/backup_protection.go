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

package gc

import (
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

const backupLeaseTTL = 20 * time.Minute

type backupLease struct {
	ts      types.TS
	renewed time.Time
}

type backupLeases struct {
	sync.Mutex
	byOwner map[types.Uuid]backupLease
}

// A checkpoint is protected if its end is <= any marker, so the largest
// marker suffices for filtering. Object visibility needs every individual point.
type backupSnapshot struct {
	latest backupLease
	points []types.TS
}

// Also sweep on admission so abandoned leases cannot accumulate while GC
// is disabled. A scan costs O(number of overlapping backups).
func (b *backupLeases) expireLocked(now time.Time) {
	for owner, lease := range b.byOwner {
		if now.Sub(lease.renewed) > backupLeaseTTL {
			delete(b.byOwner, owner)
		}
	}
}

func (b *backupLeases) snapshot() (snap backupSnapshot) {
	b.Lock()
	defer b.Unlock()
	b.expireLocked(time.Now())
	if len(b.byOwner) == 0 {
		return snap
	}
	snap.points = make([]types.TS, 0, len(b.byOwner))
	for _, lease := range b.byOwner {
		if lease.ts.GT(&snap.latest.ts) || len(snap.points) == 0 {
			snap.latest = lease
		}
		snap.points = append(snap.points, lease.ts)
	}
	return
}

// Serialize admission with the entire delete phase of Process. Never wait for
// a busy cleaner and install a new lease after the caller has timed out.
func (c *checkpointCleaner) setBackupProtection(owner types.Uuid, ts types.TS) error {
	if !c.mutation.TryLock() {
		return moerr.NewInternalErrorNoCtx("checkpoint cleaner busy, retry backup")
	}
	defer c.mutation.Unlock()
	b := &c.backupProtection
	b.Lock()
	defer b.Unlock()
	if b.byOwner == nil {
		b.byOwner = make(map[types.Uuid]backupLease)
	}
	now := time.Now()
	b.expireLocked(now)
	if _, exists := b.byOwner[owner]; exists && owner != (types.Uuid{}) {
		// A duplicate admission for the same job cannot move its marker.
		return nil
	}
	b.byOwner[owner] = backupLease{ts: ts, renewed: now}
	return nil
}

func (c *checkpointCleaner) RegisterBackupLease(owner types.Uuid) error {
	if owner == (types.Uuid{}) {
		return moerr.NewInvalidArgNoCtx("backup owner", owner)
	}
	// This TN-local marker is independent of the restore point selected
	// from the checkpoint after admission.
	return c.setBackupProtection(owner, types.BuildTS(time.Now().UnixNano(), 0))
}

// Renewal cannot turn an absent lease into a new one. If GC has already
// observed expiry, a late heartbeat must fail the backup, even after restart.
func (c *checkpointCleaner) RenewBackupLease(owner types.Uuid) error {
	b := &c.backupProtection
	b.Lock()
	defer b.Unlock()
	lease, ok := b.byOwner[owner]
	now := time.Now()
	if !ok || owner == (types.Uuid{}) || now.Sub(lease.renewed) > backupLeaseTTL {
		return moerr.NewInternalErrorNoCtx("backup protection lease lost")
	}
	lease.renewed = now
	b.byOwner[owner] = lease
	return nil
}

func (c *checkpointCleaner) RemoveBackupLease(owner types.Uuid) {
	b := &c.backupProtection
	b.Lock()
	defer b.Unlock()
	delete(b.byOwner, owner)
}

// The legacy add_checker.backup and remove_checker.backup commands share
// only the reserved zero UUID. They cannot change a SQL backup's lease.
func (c *checkpointCleaner) SetBackupProtection(ts types.TS) error {
	return c.setBackupProtection(types.Uuid{}, ts)
}

func (c *checkpointCleaner) UpdateBackupProtection(ts types.TS) {
	b := &c.backupProtection
	b.Lock()
	defer b.Unlock()
	if _, ok := b.byOwner[types.Uuid{}]; ok {
		b.byOwner[types.Uuid{}] = backupLease{ts: ts, renewed: time.Now()}
	}
}

func (c *checkpointCleaner) RemoveBackupProtection() {
	c.RemoveBackupLease(types.Uuid{})
}

func (c *checkpointCleaner) GetBackupProtection() (types.TS, time.Time, bool) {
	snap := c.backupProtection.snapshot()
	return snap.latest.ts, snap.latest.renewed, len(snap.points) > 0
}
