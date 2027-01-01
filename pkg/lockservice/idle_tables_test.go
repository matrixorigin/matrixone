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
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func sweepUntilIdle(s *service) {
	k := s.remote.keeper.(*lockTableKeeper)
	for range idleSweepsLocal {
		k.sweepIdleTables(context.Background())
	}
}

// expireRoutes does what recentRouteTime without requests for binds does.
func expireRoutes(a *lockTableAllocator) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mu.recentRoutes = recentRoutes{}
}

func waitCanRelease(t *testing.T, services ...*service) {
	for _, s := range services {
		// A service is known to the allocator after its first bind.
		_, err := s.getLockTableWithCreate(context.Background(), 0, 1<<40, nil, pb.Sharding_None)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return s.remote.keeper.(*lockTableKeeper).releaseTo.Load() != nil
		}, 10*time.Second, 5*time.Millisecond)
	}
}

func allocatorTables(a *lockTableAllocator) (n int) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for _, tables := range a.mu.lockTables {
		n += len(tables)
	}
	for _, b := range a.mu.services {
		for _, tables := range b.groupTables {
			n += len(tables)
		}
	}
	return n
}

func serviceTables(s *service) (n int) {
	s.tableGroups.iter(func(uint64, lockTable) bool {
		n++
		return true
	})
	return n
}

func TestIdleTablesAreReleased(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(a *lockTableAllocator, s []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		opts := newTestRowExclusiveOptions()
		lock := func(s *service, table uint64, txn string) pb.LockTable {
			r, err := s.Lock(ctx, table, [][]byte{{1}}, []byte(txn), opts)
			require.NoError(t, err)
			return r.LockedOn
		}
		unlock := func(s *service, txn string) {
			require.NoError(t, s.Unlock(ctx, []byte(txn), timestamp.Timestamp{}))
		}

		var first pb.LockTable
		for table := uint64(1); table <= 1000; table++ {
			first = lock(s[0], table, "a")
			unlock(s[0], "a")
		}
		lock(s[0], 1, "local")
		lock(s[1], 2, "remote")
		waitCanRelease(t, s...)
		expireRoutes(a)
		sweepUntilIdle(s[1])
		expireRoutes(a)
		sweepUntilIdle(s[0])
		require.Equal(t, 2, serviceTables(s[0]), "tables with locks stay")
		require.Equal(t, 1, serviceTables(s[1]))
		require.Equal(t, 4, allocatorTables(a))

		unlock(s[1], "remote")
		require.Equal(t, s[0].serviceID, lock(s[1], 2, "b").ServiceID)
		unlock(s[1], "b")

		// The owner forgets the table and binds it again. If the other service
		// still has the old route, one transaction fails.
		unlock(s[0], "local")
		expireRoutes(a)
		sweepUntilIdle(s[0])
		require.Zero(t, serviceTables(s[0]))
		require.Zero(t, allocatorTables(a))
		require.Zero(t, a.GetLatest(7, 1))
		require.Empty(t, a.mu.lockTables, "maps of groups without tables")
		require.Empty(t, a.getServiceBinds(s[0].serviceID).groupTables)
		again := lock(s[0], 2, "c")
		unlock(s[0], "c")
		require.Greater(t, again.Version, first.Version)
		_, err := s[1].Lock(ctx, 2, [][]byte{{1}}, []byte("d"), opts)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "%v", err)
		unlock(s[1], "d")
		require.Equal(t, again, lock(s[1], 2, "d"))
		unlock(s[1], "d")

		invalid, err := a.Valid(s[0].serviceID, []byte("late"), []pb.LockTable{first})
		require.NoError(t, err)
		require.Equal(t, []uint64{first.Table}, invalid)

		// That does not happen as long as both sweep at about the same time.
		owner := s[0].remote.keeper.(*lockTableKeeper)
		other := s[1].remote.keeper.(*lockTableKeeper)
		for range idleSweepsLocal - 1 {
			owner.sweepIdleTables(ctx)
			other.sweepIdleTables(ctx)
			_, err = s[1].GetLockTableBind(0, 2)
			require.NoError(t, err)
		}
		require.Zero(t, serviceTables(s[1]))
		require.Equal(t, 1, serviceTables(s[0]))
		expireRoutes(a)
		owner.sweepIdleTables(ctx)
		require.Zero(t, serviceTables(s[0]))

		// The next service that asks gets the table.
		require.Equal(t, s[1].serviceID, lock(s[1], 2, "e").ServiceID)
		unlock(s[1], "e")
	})
}

func TestReleasedTableKeepsDefinitionChange(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(a *lockTableAllocator, s []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		waitCanRelease(t, s...)
		opts := newTestRowExclusiveOptions()
		opts.TableDefChanged = true
		_, err := s[0].Lock(ctx, 1, [][]byte{{1}}, []byte("ddl"), opts)
		require.NoError(t, err)
		changedAt := timestamp.Timestamp{PhysicalTime: 100}
		require.NoError(t, s[0].Unlock(ctx, []byte("ddl"), changedAt))
		expireRoutes(a)
		sweepUntilIdle(s[0])
		require.Zero(t, allocatorTables(a))

		opts.TableDefChanged = false
		for i, service := range []*service{s[1], s[0]} {
			for plan, stale := range map[int64]bool{99: true, 100: false} {
				opts.PlanSnapshotTs = &timestamp.Timestamp{PhysicalTime: plan}
				txn := fmt.Appendf(nil, "%d-%d", i, plan)
				r, err := service.Lock(ctx, uint64(1+i), [][]byte{{1}}, txn, opts)
				require.NoError(t, err)
				require.Equal(t, stale, r.TableDefChangedAt != nil)
				require.NoError(t, service.Unlock(ctx, txn, timestamp.Timestamp{}))
			}
		}
	})
}

// Tables are released all the time while transactions lock them. Two
// transactions that could both commit never have the same lock.
// A table can be released after a lock request found it and before it uses it. The
// request gets an error that callers retry.
func TestLockOnReleasedTable(t *testing.T) {
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, s []*service) {
		ctx := context.Background()
		_, err := s[0].Lock(ctx, 1, [][]byte{{1}}, []byte("t1"), newTestRowExclusiveOptions())
		require.NoError(t, err)
		require.NoError(t, s[0].Unlock(ctx, []byte("t1"), timestamp.Timestamp{}))
		s[0].tableGroups.get(0, 1).close(closeReasonIdle)
		_, err = s[0].Lock(ctx, 1, [][]byte{{1}}, []byte("t2"), newTestRowExclusiveOptions())
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound), err)
		require.NoError(t, s[0].Unlock(ctx, []byte("t2"), timestamp.Timestamp{}))
	})
}

func TestReleaseWhileLocking(t *testing.T) {
	// As on a CN, the services know which transactions are alive. Otherwise, they
	// are taken for orphans when another one waits long for their lock.
	var active sync.Map
	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2", "s3"}, 10*time.Second, func(a *lockTableAllocator, s []*service) {
		waitCanRelease(t, s...)
		const tables = 8
		var holders [tables]atomic.Int32
		var locked, retried, released atomic.Int64
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		stop := time.Now().Add(3 * time.Second)

		var wg sync.WaitGroup
		for i, service := range s {
			wg.Go(func() {
				for time.Now().Before(stop) {
					before := serviceTables(service)
					if rand.IntN(2) == 0 {
						expireRoutes(a)
					}
					sweepUntilIdle(service)
					if serviceTables(service) < before {
						released.Add(1)
					}
				}
			})
			for j := range 4 {
				wg.Go(func() {
					for n := 0; time.Now().Before(stop); n++ {
						table := rand.IntN(tables)
						txn := fmt.Appendf(nil, "%d-%d-%d", i, j, n)
						active.Store(string(txn), nil)
						r, err := service.Lock(ctx, uint64(table+1), [][]byte{{1}}, txn, newTestRowExclusiveOptions())
						if err != nil {
							if !moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) &&
								!moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound) {
								t.Errorf("lock: %v", err)
							}
							retried.Add(1)
						} else {
							invalid, err := a.Valid(service.serviceID, txn, []pb.LockTable{r.LockedOn})
							if err != nil {
								t.Errorf("valid: %v", err)
							} else if len(invalid) == 0 {
								locked.Add(1)
								if holders[table].Add(1) != 1 {
									t.Error("two transactions have the lock")
								}
								time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
								holders[table].Add(-1)
							}
						}
						if err := service.Unlock(ctx, txn, timestamp.Timestamp{}); err != nil {
							t.Errorf("unlock: %v", err)
						}
						active.Delete(string(txn))
						time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond)
					}
				})
			}
		}
		wg.Wait()
		t.Logf("locked %d, retried %d, released %d times", locked.Load(), retried.Load(), released.Load())
		require.Positive(t, locked.Load())
		require.Positive(t, released.Load())
	}, func(c *Config) {
		c.TxnIterFunc = func(fn func([]byte) bool) {
			active.Range(func(txn, _ any) bool { return fn([]byte(txn.(string))) })
		}
	})
}

// A service gets the bind of an idle table from the allocator. Before its lock
// request reaches the owner, the owner releases the table. The lock must succeed.
func TestReleaseBetweenBindAndLock(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, s []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		waitCanRelease(t, s...)
		const table = 7
		lock := func(s *service, txn string) error {
			_, err := s.Lock(ctx, table, [][]byte{{1}}, []byte(txn), newTestRowExclusiveOptions())
			return errors.Join(err, s.Unlock(ctx, []byte(txn), timestamp.Timestamp{}))
		}
		require.NoError(t, lock(s[0], "t1"))
		route, err := s[1].getLockTableWithCreate(ctx, 0, table, nil, pb.Sharding_None)
		require.NoError(t, err)
		require.Equal(t, s[0].serviceID, route.getBind().ServiceID)
		sweepUntilIdle(s[0])
		require.Nil(t, s[0].tableGroups.get(0, table))
		require.NoError(t, lock(s[1], "t2"))
	})
}

// As above, but the other service gives up before it sends the lock. Nobody
// releases the table again, so the allocator has to forget it by itself. It must
// not if the owner uses the table again.
func TestAbandonedRouteIsReleased(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(a *lockTableAllocator, s []*service) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		waitCanRelease(t, s...)
		expireRoutes(a) // of waitCanRelease
		const abandoned, used, tables = 1, 2, 2
		lock := func(table uint64, txn string) pb.LockTable {
			r, err := s[0].Lock(ctx, table, [][]byte{{1}}, []byte(txn), newTestRowExclusiveOptions())
			require.NoError(t, err)
			return r.LockedOn
		}
		unlock := func(txn string) {
			require.NoError(t, s[0].Unlock(ctx, []byte(txn), timestamp.Timestamp{}))
		}
		deferred := func() int {
			a.mu.RLock()
			defer a.mu.RUnlock()
			return len(a.mu.deferredReleases)
		}
		for table := uint64(1); table <= tables; table++ {
			lock(table, "t1")
			unlock("t1")
			_, err := s[1].getLockTableWithCreate(ctx, 0, table, nil, pb.Sharding_None)
			require.NoError(t, err)
		}
		sweepUntilIdle(s[0])
		sweepUntilIdle(s[1])
		require.Zero(t, serviceTables(s[0]))
		require.Zero(t, serviceTables(s[1]))
		require.Equal(t, tables, deferred())

		// Too early: a lock can still be on its way.
		a.releaseDeferred(time.Now())
		require.Equal(t, tables, deferred())

		bind := lock(used, "t2")
		require.Equal(t, 1, deferred())
		a.releaseDeferred(time.Now().Add(2 * recentRouteTime))
		require.Zero(t, deferred())
		require.False(t, a.GetLatest(0, abandoned).Valid)
		require.Equal(t, bind, a.GetLatest(0, used))
		committing := []pb.LockTable{bind}
		invalid, err := a.Valid(s[0].serviceID, []byte("t2"), committing)
		require.NoError(t, err)
		require.Empty(t, invalid)
		unlock("t2")

		// A release during a commit waits for it in the same way.
		expireRoutes(a)
		sweepUntilIdle(s[0])
		a.releaseDeferred(time.Now())
		require.Equal(t, 1, deferred())
		require.Equal(t, bind, a.GetLatest(0, used))
		a.FinishCommit(s[0].serviceID, []byte("t2"), committing)
		a.releaseDeferred(time.Now())
		require.Zero(t, deferred())
		require.Zero(t, allocatorTables(a))
	})
}

func TestRecentRoutes(t *testing.T) {
	var routes recentRoutes
	start := time.Unix(1000, 0)
	at := func(d time.Duration) time.Time { return start.Add(d) }
	a, b := pb.LockTable{Table: 1}, pb.LockTable{Table: 1, Group: 1}
	require.False(t, routes.has(a, start))
	routes.add(a, start)
	require.True(t, routes.has(a, start))
	require.False(t, routes.has(b, start))
	routes.add(b, at(recentRouteTime-1))
	require.True(t, routes.has(a, at(recentRouteTime-1)))
	require.False(t, routes.has(a, at(recentRouteTime)))
	require.True(t, routes.has(b, at(2*recentRouteTime-2)))
	routes.add(a, at(2*recentRouteTime-1))
	require.True(t, routes.has(a, at(3*recentRouteTime-2)))
	require.False(t, routes.has(b, at(3*recentRouteTime-2)))
	require.Less(t, recentRouteTime, (idleSweepsLocal-1)*idleSweepInterval)
	require.False(t, routes.has(a, at(6*recentRouteTime)))
	require.Empty(t, routes.current)
	require.Empty(t, routes.previous)
}
