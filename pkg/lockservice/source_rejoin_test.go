// Copyright 2022 Matrix Origin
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
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func retireSourceForTest(t *testing.T, a *lockTableAllocator, sid string) CommitRequestMeta {
	t.Helper()
	b := a.getServiceBinds(sid)
	require.NotNil(t, b)
	generation, _ := b.timeoutSnapshot(time.Now(), 0)
	ctl := a.getCtl(sid)
	require.True(t, a.disableTableBindsAtGeneration(b, generation, ctl, ctl.currentRecoveryEpoch()))
	return CommitRequestMeta{Recovery: RecoveryStamp{AllocatorID: a.allocatorID, Epoch: b.sourceEpoch}}
}

func TestRetiredSourceTransactionBirth(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		const sid = "source"
		a.Get("owner", 0, 2, 2, pb.Sharding_None)
		routes := func() []pb.LockTable {
			return []pb.LockTable{a.getBind(sid, 0, 1, 1, pb.Sharding_None, true), a.getBind(sid, 0, 2, 2, pb.Sharding_None, true)}
		}
		old := routes()
		var prior CommitRequestMeta
		for range 2 {
			meta := retireSourceForTest(t, a, sid)
			id := []byte("writer")
			a.resumeService(sid)
			meta.Recovery.Epoch = a.retiredEpoch[sid].epoch
			invalid, err := a.Valid(sid, id, old, meta)
			require.NoError(t, err)
			require.ElementsMatch(t, []uint64{1, 2}, invalid)
			fresh := routes()
			_, err = a.Valid(sid, []byte("fresh-no-locks"), nil, meta)
			require.NoError(t, err)
			a.FinishCommit(sid, []byte("fresh-no-locks"))
			for _, bad := range []CommitRequestMeta{{}, prior, {Recovery: RecoveryStamp{Epoch: meta.Recovery.Epoch, AllocatorID: "previous"}}} {
				_, err := a.Valid(sid, id, fresh, bad)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
			}
			for _, bad := range []CommitRequestMeta{{}, prior} {
				_, err = a.Valid(sid, []byte("stale-no-locks"), nil, bad)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
			}
			missing := fresh[1]
			missing.SourceEpoch = 0
			_, err = a.Valid(sid, id, []pb.LockTable{fresh[0], missing}, meta)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
			for _, group := range [][]pb.LockTable{fresh, fresh[:1], fresh[1:]} {
				invalid, err = a.Valid(sid, id, group, meta)
				require.NoError(t, err)
				require.Empty(t, invalid)
				a.FinishCommit(sid, id)
			}
			a.getCtl(sid).tryCannotCommit("blocked")
			_, err = a.Valid(sid, []byte("blocked"), fresh, meta)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
			old, prior = fresh, meta
		}
		a.AddInvalidService(sid)
		_, err := a.Valid(sid, []byte("later"), old, prior)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))
	})
}

func TestRetiredSourceFirstFreshBeforeOld(t *testing.T) {
	runLockServiceTests(t, []string{"source", "owner"}, func(a *lockTableAllocator, nodes []*service) {
		s, owner := nodes[0], nodes[1]
		ctx := t.Context()
		lock := func(n *service, table uint64, id string) pb.LockTable {
			r, err := n.Lock(ctx, table, [][]byte{[]byte(id)}, []byte(id), newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, n.Unlock(ctx, []byte(id), timestamp.Timestamp{}))
			return r.LockedOn
		}
		lock(owner, 2, "seed")
		local := lock(s, 1, "local")
		old := lock(s, 2, "old")
		meta := retireSourceForTest(t, a, s.serviceID)
		s.rejoin.latest.Store(&retirementSample{sent: time.Now().Add(-time.Hour)})
		stamp := s.TxnRecoveryStamp(ctx, nil)
		require.Equal(t, meta.Recovery, stamp)
		require.Nil(t, a.getServiceBinds(s.serviceID))
		require.Nil(t, s.tableGroups.get(0, 1))
		require.Nil(t, s.tableGroups.get(0, 2))
		fresh := []pb.LockTable{lock(s, 1, "fresh-local"), lock(s, 2, "fresh-remote")}
		// The service can register fresh binds before its next keepalive. That
		// keepalive must clear the old inactive marker without advancing the new
		// registration epoch a second time.
		for range 2 {
			require.True(t, a.KeepLockTableBind(s.serviceID))
		}
		invalid, err := a.Valid(s.serviceID, []byte("fresh"), fresh, meta)
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.FinishCommit(s.serviceID, []byte("fresh"))
		_, err = a.Valid(s.serviceID, []byte("fresh-no-locks"), nil, meta)
		require.NoError(t, err)
		a.FinishCommit(s.serviceID, []byte("fresh-no-locks"))
		zeroEpoch := fresh[1]
		zeroEpoch.SourceEpoch = 0
		allocator := s.allocatorStateSnapshot()
		_, err = s.publishLockTableBindFromAllocator(
			ctx, "test-zero-epoch", zeroEpoch.Group, zeroEpoch.Table, zeroEpoch,
			allocator, allocator,
		)
		require.ErrorIs(t, err, ErrLockTableBindChanged)
		invalid, err = a.Valid(s.serviceID, []byte("old"), []pb.LockTable{local, old})
		require.NoError(t, err)
		require.Len(t, invalid, 2)
		s.observeRetirement(time.Now(), pb.KeepLockTableBindResponse{AllocatorID: a.allocatorID, RetiredEpoch: stamp.Epoch})
		require.NotNil(t, s.tableGroups.get(0, 2))
		require.True(t, s.retiredBind(old))
		require.False(t, s.retiredBind(fresh[1]))
	})
}

func TestRenewalReleasedByKeeper(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &service{serviceID: "source"}
		s.cfg.KeepBindTimeout.Duration = time.Second
		last := &retirementSample{sent: time.Now().Add(-time.Minute)}
		s.rejoin.latest.Store(last)
		calls := 0
		s.remote.client = &forwardTestClient{send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
			calls++
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		results := make(chan RecoveryStamp, 32)
		for range cap(results) {
			go func() { results <- s.TxnRecoveryStamp(ctx, nil) }()
		}
		synctest.Wait()
		require.Equal(t, 1, calls)
		require.Empty(t, results)
		canceled, stop := context.WithCancel(ctx)
		stop()
		require.Empty(t, s.TxnRecoveryStamp(canceled, nil))
		s.observeRetirement(last.sent.Add(-time.Second), pb.KeepLockTableBindResponse{AllocatorID: "old"})
		synctest.Wait()
		require.Empty(t, results)
		time.Sleep(40 * time.Millisecond)
		s.tableGroups = &lockTableHolders{holders: make(map[uint32]*lockTableHolder)}
		s.observeRetirement(time.Now(), pb.KeepLockTableBindResponse{OK: true, AllocatorID: "current", RetiredEpoch: 7})
		synctest.Wait()
		require.Len(t, results, cap(results))
		for range cap(results) {
			require.Equal(t, RecoveryStamp{AllocatorID: "current", Epoch: 7}, <-results)
		}
		require.NoError(t, ctx.Err())
		require.Nil(t, s.rejoin.pending)
		require.True(t, s.rejoin.retryAt.IsZero())
	})
}

func TestRenewalFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &service{serviceID: "source"}
		s.cfg.KeepBindTimeout.Duration = time.Second
		last := &retirementSample{sent: time.Now().Add(-time.Minute)}
		s.rejoin.latest.Store(last)
		calls := 0
		s.remote.client = &forwardTestClient{send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
			calls++
			require.True(t, req.KeepLockTableBind.RenewOnly)
			return nil, errors.New("unavailable")
		}}
		for range 1000 {
			require.Empty(t, s.TxnRecoveryStamp(t.Context(), nil))
		}
		require.Equal(t, 1, calls)
		require.Same(t, last, s.rejoin.latest.Load())
		time.Sleep(renewalRetryDelay)
		s.TxnRecoveryStamp(t.Context(), nil)
		require.Equal(t, 2, calls)
		s.observeRetirement(time.Now(), pb.KeepLockTableBindResponse{OK: true, AllocatorID: "current"})
		require.True(t, s.rejoin.retryAt.IsZero())
	})
}

func TestResumeForcesRecoveryStampRenewal(t *testing.T) {
	s := &service{serviceID: "source", tableGroups: &lockTableHolders{holders: make(map[uint32]*lockTableHolder)}}
	s.cfg.KeepBindTimeout.Duration = time.Second
	state := allocatorState{id: "allocator", version: 7}
	s.lastAllocatorState.Store(&state)
	s.rejoin.latest.Store(&retirementSample{
		RecoveryStamp: RecoveryStamp{AllocatorID: "allocator", Epoch: 1}, sent: time.Now(),
	})
	var renewals int
	s.remote.client = &forwardTestClient{send: func(_ context.Context, req *pb.Request) (*pb.Response, error) {
		resp := acquireResponse()
		switch req.Method {
		case pb.Method_ResumeInvalidCN:
			return resp, nil
		case pb.Method_KeepLockTableBind:
			renewals++
			resp.KeepLockTableBind = pb.KeepLockTableBindResponse{
				OK: true, AllocatorID: "allocator", AllocatorVersion: 7, RetiredEpoch: 2,
			}
			return resp, nil
		default:
			releaseResponse(resp)
			return nil, errors.New("unexpected request")
		}
	}}
	require.NoError(t, s.Resume())
	stamp := s.TxnRecoveryStamp(t.Context(), nil)
	require.Equal(t, RecoveryStamp{AllocatorID: "allocator", Epoch: 2}, stamp)
	require.Equal(t, 1, renewals)
}

// Resume advances the CN registration epoch after a failed active-transaction
// probe. That must evict this CN's remote routes, while keeping its local
// lock-table state because other CNs can still hold locks on it.
func TestResumeAfterProbeFailureKeepsOwnerLocks(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "holder", "contender"}, func(a *lockTableAllocator, nodes []*service) {
		owner, holder, contender := nodes[0], nodes[1], nodes[2]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const table = 783
		opts := newTestRowExclusiveOptions()
		opts.Policy = pb.WaitPolicy_FastFail

		seed, err := owner.Lock(ctx, table, [][]byte{[]byte("seed")}, []byte("seed"), opts)
		require.NoError(t, err)
		_, err = a.Valid(owner.serviceID, []byte("seed-commit"), []pb.LockTable{seed.LockedOn})
		require.NoError(t, err)
		a.FinishCommit(owner.serviceID, []byte("seed-commit"))
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))

		first, err := holder.Lock(ctx, table, [][]byte{[]byte("row")}, []byte("holder"), opts)
		require.NoError(t, err)
		defer func() { require.NoError(t, holder.Unlock(ctx, []byte("holder"), timestamp.Timestamp{})) }()
		local := owner.tableGroups.get(0, table)
		require.NotNil(t, local)

		const remoteTable = 784
		remoteOwner, err := holder.Lock(ctx, remoteTable, [][]byte{[]byte("seed")}, []byte("remote-seed"), opts)
		require.NoError(t, err)
		require.NoError(t, holder.Unlock(ctx, []byte("remote-seed"), timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, remoteTable, [][]byte{[]byte("row")}, []byte("remote-route"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("remote-route"), timestamp.Timestamp{}))
		remote := owner.tableGroups.get(0, remoteTable)
		require.NotNil(t, remote)
		require.Equal(t, remoteOwner.LockedOn.ServiceID, remote.getBind().ServiceID)

		calls := 0
		a.cleanCommitStateOnce(ctx, func(_ context.Context, serviceID string) (bool, [][]byte, error) {
			if serviceID == owner.serviceID {
				calls++
				return false, nil, moerr.NewBackendClosedNoCtx()
			}
			return true, nil, nil
		}, time.Hour)
		require.Equal(t, getActiveTxnMaxAttempts, calls)
		require.True(t, a.HasInvalidService(owner.serviceID))

		require.NoError(t, owner.Resume())
		owner.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)
		require.Same(t, local, owner.tableGroups.get(0, table),
			"registration renewal must preserve the live owner lock table")
		require.Nil(t, owner.tableGroups.get(0, remoteTable),
			"registration renewal must evict stale remote routes")

		warm, err := owner.Lock(ctx, table, [][]byte{[]byte("other")}, []byte("warm"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("warm"), timestamp.Timestamp{}))
		_, err = contender.Lock(ctx, table, [][]byte{[]byte("row")}, []byte("contender"), opts)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict),
			"the holder's lock must continue blocking after owner registration renewal")
		contender.Unlock(ctx, []byte("contender"), timestamp.Timestamp{})
		require.Equal(t, local.getBind().Version, warm.LockedOn.Version)
		require.Equal(t, first.LockedOn.ServiceID, warm.LockedOn.ServiceID)
	})
}

func TestResumeAfterBindRetirementEvictsLocalTable(t *testing.T) {
	runLockServiceTests(t, []string{"owner"}, func(a *lockTableAllocator, nodes []*service) {
		owner := nodes[0]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const table = 785
		opts := newTestRowExclusiveOptions()
		seed, err := owner.Lock(ctx, table, [][]byte{[]byte("seed")}, []byte("seed"), opts)
		require.NoError(t, err)
		_, err = a.Valid(owner.serviceID, []byte("seed-commit"), []pb.LockTable{seed.LockedOn})
		require.NoError(t, err)
		a.FinishCommit(owner.serviceID, []byte("seed-commit"))
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
		old := owner.tableGroups.get(0, table)
		require.NotNil(t, old)

		binds := a.getServiceBinds(owner.serviceID)
		gen, _ := binds.timeoutSnapshot(time.Now(), 0)
		ctl := a.getCtl(owner.serviceID)
		require.True(t, a.disableTableBindsAtGeneration(binds, gen, ctl, ctl.currentRecoveryEpoch()))
		require.NoError(t, owner.Resume())
		owner.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)
		require.Nil(t, owner.tableGroups.get(0, table),
			"a bind-retired owner must discard the old local table")

		fresh, err := owner.Lock(ctx, table, [][]byte{[]byte("fresh")}, []byte("fresh"), opts)
		require.NoError(t, err)
		require.NotSame(t, old, owner.tableGroups.get(0, table))
		require.NotEqual(t, seed.LockedOn.Version, fresh.LockedOn.Version)
		require.NoError(t, owner.Unlock(ctx, []byte("fresh"), timestamp.Timestamp{}))
	})
}

// A table rebound after its owner was retired belongs to the new owner
// registration. A delayed Resume must not delete it, because remote CNs can
// already hold locks through that new binding.
func TestLateResumePreservesOwnerTableReboundAfterRetirement(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "holder", "contender"}, func(a *lockTableAllocator, nodes []*service) {
		owner, holder, contender := nodes[0], nodes[1], nodes[2]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const table = 1786
		opts := newTestRowExclusiveOptions()
		opts.Policy = pb.WaitPolicy_FastFail
		seed, err := owner.Lock(ctx, table, [][]byte{[]byte("seed")}, []byte("seed"), opts)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))

		oldBinds := a.getServiceBinds(owner.serviceID)
		generation, _ := oldBinds.timeoutSnapshot(time.Now(), 0)
		ctl := a.getCtl(owner.serviceID)
		require.True(t, a.disableTableBindsAtGeneration(oldBinds, generation, ctl, ctl.currentRecoveryEpoch()))
		owner.ForceRefreshLockTableBinds([]uint64{table}, func(b pb.LockTable) bool {
			return b.Version == seed.LockedOn.Version
		})

		fresh, err := owner.Lock(ctx, table, [][]byte{[]byte("seed-after-retirement")}, []byte("fresh"), opts)
		require.NoError(t, err)
		require.Greater(t, fresh.LockedOn.Version, seed.LockedOn.Version)
		require.NoError(t, owner.Unlock(ctx, []byte("fresh"), timestamp.Timestamp{}))
		newOwnerTable := owner.tableGroups.get(0, table)
		require.NotNil(t, newOwnerTable)

		held, err := holder.Lock(ctx, table, [][]byte{[]byte("row")}, []byte("holder"), opts)
		require.NoError(t, err)
		require.Equal(t, owner.serviceID, held.LockedOn.ServiceID)
		defer func() { _ = holder.Unlock(ctx, []byte("holder"), timestamp.Timestamp{}) }()

		require.NoError(t, owner.Resume())
		owner.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)
		require.Same(t, newOwnerTable, owner.tableGroups.get(0, table),
			"Resume may invalidate the old registration, but must retain a table rebound after retirement")

		_, err = contender.Lock(ctx, table, [][]byte{[]byte("row")}, []byte("contender"), opts)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict),
			"a live remote holder must continue to block the row")
	})
}

// A failed active-txn probe fences the requester, even when its keeper
// still reaches TN. No write can trigger Resume if every Lock fails first.
func TestProbeRecoveryBeforeCommit(t *testing.T) {
	for _, renewOnly := range []bool{false, true} {
		name := "keeper"
		if renewOnly {
			name = "renew-only"
		}
		t.Run(name, func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(t, []string{"source", "owner"}, time.Hour, func(a *lockTableAllocator, nodes []*service) {
				source, owner := nodes[0], nodes[1]
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				const remote = 7840
				lock := func(s *service, table uint64, id string) pb.LockTable {
					t.Helper()
					r, err := s.Lock(ctx, table, [][]byte{[]byte(id)}, []byte(id), newTestRowExclusiveOptions())
					require.NoError(t, err)
					require.NoError(t, s.Unlock(ctx, []byte(id), timestamp.Timestamp{}))
					return r.LockedOn
				}
				lock(owner, remote, "seed")
				prior := CommitRequestMeta{Recovery: source.TxnRecoveryStamp(ctx, nil)}
				old := lock(source, remote, "old")
				require.NotZero(t, old.SourceEpoch)
				require.True(t, validAndFinish(a, source.serviceID, "normal", []pb.LockTable{old}, prior))
				beat := func() { source.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx) }
				a.cleanCommitStateOnce(ctx, func(_ context.Context, sid string) (bool, [][]byte, error) {
					if sid == source.serviceID {
						return false, nil, moerr.NewBackendClosedNoCtx()
					}
					return true, nil, nil
				}, time.Hour)
				require.True(t, a.HasInvalidService(source.serviceID))
				if renewOnly {
					source.renewRegistration(ctx)
				} else {
					beat()
				}
				fresh := CommitRequestMeta{Recovery: source.TxnRecoveryStamp(ctx, nil)}
				require.Greater(t, fresh.Recovery.Epoch, prior.Recovery.Epoch)
				route := lock(source, remote, "reacquire")
				require.Greater(t, route.SourceEpoch, fresh.Recovery.Epoch)
				require.Equal(t, old.Version, route.Version)
				require.Equal(t, owner.serviceID, route.ServiceID)
				local := lock(source, remote+1, "cold")
				require.Equal(t, source.serviceID, local.ServiceID)
				require.False(t, validAndFinish(a, source.serviceID, "old-route", []pb.LockTable{old}, fresh))
				require.False(t, validAndFinish(a, source.serviceID, "old-bindless", nil, prior))
				require.False(t, validAndFinish(a, source.serviceID, "borrow", []pb.LockTable{route}, prior))
				// Delayed explicit Resume and repeated keepalives must be idempotent.
				require.NoError(t, source.Resume())
				beat()
				require.Equal(t, fresh.Recovery, source.TxnRecoveryStamp(ctx, nil))
				require.True(t, validAndFinish(a, source.serviceID, "fresh", []pb.LockTable{route, local}, fresh))
				a.cleanCommitStateOnce(ctx, func(context.Context, string) (bool, [][]byte, error) { return true, nil, nil }, time.Nanosecond)
				beat()
				require.Zero(t, source.TxnRecoveryStamp(ctx, nil).Epoch)
				source.ForceRefreshLockTableBinds([]uint64{remote}, nil)
				again := lock(source, remote, "after-expiry")
				require.Equal(t, route.SourceEpoch, again.SourceEpoch)
				require.True(t, validAndFinish(a, source.serviceID, "after-expiry", []pb.LockTable{again}, CommitRequestMeta{}))
			}, func(cfg *Config) {
				cfg.KeepBindDuration.Duration = time.Hour
				cfg.KeepRemoteLockDuration.Duration = time.Hour
			})
		})
	}
}
