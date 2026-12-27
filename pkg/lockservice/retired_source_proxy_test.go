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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestRetirementRespectsAllSharers(t *testing.T) {
	tests := []struct {
		name        string
		proxy       bool
		admitLeader bool
		unrelated   bool
		otherTable  uint64
		otherGroup  uint32
		expired     bool
		live        bool
	}{
		{name: "direct-follower"},
		{name: "proxy-leader", proxy: true, admitLeader: true},
		{name: "proxy-follower", proxy: true},
		{name: "unrelated-commit", proxy: true, unrelated: true},
		{name: "proxy-other-table", proxy: true, otherTable: 79},
		{name: "proxy-other-group", proxy: true, otherTable: 77, otherGroup: 1},
		{name: "expired-proxy", proxy: true, otherTable: 79, expired: true},
		{name: "live-expired-proxy-follower", proxy: true, live: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(t, []string{"owner", "source"}, time.Hour, func(a *lockTableAllocator, nodes []*service) {
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				owner, source := nodes[0], nodes[1]
				const table = 77
				row := []byte("one")
				rows := [][]byte{row}
				shared := newTestRowSharedOptions()
				exclusive := newTestRowExclusiveOptions()
				exclusive.Policy = pb.WaitPolicy_FastFail
				unlock := func(s *service, id []byte) { require.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{})) }
				_, err := owner.Lock(ctx, table, rows, []byte("seed"), shared)
				require.NoError(t, err)
				unlock(owner, []byte("seed"))
				leader, follower := []byte("leader"), []byte("follower")
				first, err := source.Lock(ctx, table, rows, leader, shared)
				require.NoError(t, err)
				defer unlock(source, leader)
				second, err := source.Lock(ctx, table, rows, follower, shared)
				require.NoError(t, err)
				defer unlock(source, follower)
				require.Equal(t, first.LockedOn, second.LockedOn)
				h := owner.activeTxnHolder.(*mapBasedTxnHolder)
				require.True(t, h.hasActiveTxn(leader))
				require.Equal(t, !tc.proxy, h.hasActiveTxn(follower))
				// The representative also holds an independent grant at the
				// same owner. Only the first table is shared with the follower.
				if tc.otherTable != 0 {
					opts := shared
					opts.Group = tc.otherGroup
					_, err := owner.Lock(ctx, tc.otherTable, rows, []byte("seed-other"), opts)
					require.NoError(t, err)
					unlock(owner, []byte("seed-other"))
					other, err := source.Lock(ctx, tc.otherTable, rows, leader, opts)
					require.NoError(t, err)
					require.Equal(t, owner.serviceID, other.LockedOn.ServiceID)
				}
				// A transaction with a shared read also wrote an unrelated row.
				admitted := follower
				if tc.admitLeader {
					admitted = leader
				}
				if tc.unrelated {
					admitted = []byte("unrelated")
					defer unlock(source, admitted)
					// Exercise a real remote commit at this owner, so it enters
					// the same protection index as the shared grant.
					_, err := owner.Lock(ctx, table+1, rows, []byte("seed-write"), exclusive)
					require.NoError(t, err)
					unlock(owner, []byte("seed-write"))
				}
				write, err := source.Lock(ctx, table+1, [][]byte{[]byte("write")}, admitted, exclusive)
				require.NoError(t, err)
				binds := []pb.LockTable{second.LockedOn, write.LockedOn}
				if tc.unrelated {
					require.Equal(t, owner.serviceID, write.LockedOn.ServiceID)
					require.NotZero(t, write.LockedOn.SourceEpoch)
					binds = []pb.LockTable{write.LockedOn}
				}
				bad, err := a.Valid(source.serviceID, admitted, binds)
				require.NoError(t, err)
				require.Empty(t, bad)
				finish := sync.OnceFunc(func() { a.FinishCommit(source.serviceID, admitted) })
				defer finish()
				contender := func(id string, group uint32, table uint64) error {
					opts := exclusive
					opts.Group = group
					_, err := owner.Lock(ctx, table, rows, []byte(id), opts)
					unlock(owner, []byte(id))
					return err
				}
				// Each probe can enqueue recovery before returning. Drain it before
				// the next probe tries to lock the same representative or we check the grant.
				waitForRecovery := func() {
					t.Helper()
					gate := &owner.recovery
					require.Eventually(t, func() bool {
						gate.mu.Lock()
						defer gate.mu.Unlock()
						return gate.queue != nil && gate.workers == 0 && len(gate.pending) == 0
					}, 3*time.Second, time.Millisecond)
				}
				// The owner's lock RPC may reply while the representative is still
				// busy. A skipped TryLock leaves no worker to drain. Wait for an
				// allocator reply for this probe before checking the grant.
				var proof *recoveryProofClient
				if tc.proxy {
					proof = &recoveryProofClient{Client: owner.remote.client}
					owner.remote.client = proof
					defer func() { owner.remote.client = proof.Client }()
				}
				probeAndDrain := func(probe func()) {
					t.Helper()
					if proof == nil {
						probe()
					} else {
						proof.replied.Store(false)
						deadline := time.Now().Add(3 * time.Second)
						for !proof.replied.Load() {
							require.True(t, time.Now().Before(deadline), "no recovery reply for the proxy")
							probe()
							time.Sleep(time.Millisecond)
						}
					}
					waitForRecovery()
				}
				if tc.live {
					require.True(t, a.KeepLockTableBind(source.serviceID))
					lt := owner.tableGroups.get(0, table).(*localLockTable)
					key := getRemoteLockBindKey(source.serviceID, lt.bind)
					h.mu.Lock()
					h.mu.remoteLockBinds[key] = time.Now().Add(-2 * owner.cfg.RemoteLockTimeout.Duration)
					h.mu.Unlock()
					h.validTxn = func(pb.WaitTxn) (bool, error) { return false, nil }
					txn := pb.WaitTxn{TxnID: leader, CreatedOn: source.serviceID}
					probeAndDrain(func() {
						require.True(t, h.remoteOrphanFence(txn, nil, 0).IsEmpty(),
							"service timeout cannot use the representative as the proxy cohort")
					})
					require.NoError(t, owner.unlockRemoteOrphan(ctx, leader, timestamp.Timestamp{PhysicalTime: 1}))
					waitForRecovery()
					owner.events.checkOrphan(checkOrphan{lt: lt, key: row})
					waitForRecovery()
					require.True(t, h.hasActiveTxn(leader))
					require.True(t, moerr.IsMoErrCode(contender("live-still-shared", 0, table), moerr.ErrLockConflict),
						"expiring the owner's bind must not release an active proxy cohort")
					return
				}
				require.True(t, moerr.IsMoErrCode(contender("before", 0, table), moerr.ErrLockConflict))
				// Model a paused source while TN is between Valid and FinishCommit.
				// Do not alter the holder, the grant, the TN commit state or the RPC to TN.
				retireSourceForTest(t, a, source.serviceID)
				h.validTxn = func(pb.WaitTxn) (bool, error) { return false, context.DeadlineExceeded }
				recoverTable := func(group uint32, table uint64, expired bool) {
					t.Helper()
					lt := owner.tableGroups.get(group, table).(*localLockTable)
					key := getRemoteLockBindKey(source.serviceID, lt.bind)
					h.mu.Lock()
					if expired {
						delete(h.mu.remoteLockBinds, key)
					} else {
						h.mu.remoteLockBinds[key] = time.Now().Add(-3 * owner.cfg.KeepBindTimeout.Duration)
					}
					h.mu.Unlock()
					require.Equal(t, !expired, h.hasRemoteLockBind(source.serviceID, lt.bind, owner.cfg.RemoteLockTimeout.Duration))
					probeAndDrain(func() {
						owner.events.checkOrphan(checkOrphan{lt: lt, key: row})
					})
				}
				if tc.otherTable != 0 {
					require.True(t, moerr.IsMoErrCode(contender("other-before", tc.otherGroup, tc.otherTable), moerr.ErrLockConflict))
					recoverTable(tc.otherGroup, tc.otherTable, tc.expired)
					require.NoError(t, contender("other-after", tc.otherGroup, tc.otherTable))
					require.True(t, moerr.IsMoErrCode(contender("still-shared", 0, table), moerr.ErrLockConflict),
						"recovering another bind released a proxy grant during its follower's commit")
				}
				recoverTable(0, table, tc.expired)
				state, ok := a.getCtl(source.serviceID).getCommitState(string(admitted))
				require.True(t, ok)
				require.Equal(t, uint32(1), state.inflight)
				err = contender("after", 0, table)
				if tc.unrelated {
					require.NoError(t, err, "unrelated admitted Commit should not hold recovery of this bind")
					return
				}
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "exclusive granted during commit: %v", err)
				if tc.expired {
					h.valid = func(string) (bool, error) { return false, nil }
					timeout := owner.cfg.RemoteLockTimeout.Duration
					h.mu.Lock()
					h.mu.remoteServices[source.serviceID].Value.time = time.Now().Add(-2 * timeout)
					h.mu.Unlock()
					expired := h.getTimeoutRemoveTxn(make(map[string]struct{}), nil, make(map[string]timestamp.Timestamp), timeout)
					require.NotContains(t, expired, leader, "service timeout authorized a protected representative")
					waitForRecovery()
				}
				finish()
				recoverTable(0, table, tc.expired)
				require.NoError(t, contender("finished", 0, table))
				require.False(t, h.hasActiveTxn(leader))
				require.False(t, h.hasActiveTxn(follower))
			}, func(c *Config) {
				c.EnableRemoteLocalProxy = tc.proxy
				c.KeepBindDuration.Duration = time.Hour
				c.KeepRemoteLockDuration.Duration = time.Hour
			})
		})
	}
}

// No waiter drives this test. The timeout sweep must retain responsibility
// even if its first attempt cannot obtain or apply an allocator proof.
func TestProxyTimeoutRetriesUntilReleased(t *testing.T) {
	for _, failure := range []string{"busy", "full", "rpc"} {
		t.Run(failure, func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(t, []string{"owner", "source"}, time.Hour, func(a *lockTableAllocator, nodes []*service) {
				owner, source := nodes[0], nodes[1]
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				h := owner.activeTxnHolder.(*mapBasedTxnHolder)
				id := []byte("leader")
				rows := [][]byte{[]byte("row")}
				ex := newTestRowExclusiveOptions()
				ex.Policy = pb.WaitPolicy_FastFail
				const table = 77
				_, err := owner.Lock(ctx, table, rows, []byte("seed"), ex)
				require.NoError(t, err)
				require.NoError(t, owner.Unlock(ctx, []byte("seed"), timestamp.Timestamp{}))
				_, err = source.Lock(ctx, table, rows, id, newTestRowSharedOptions())
				require.NoError(t, err)
				defer func() { require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{})) }()
				retireSourceForTest(t, a, source.serviceID)
				h.valid = func(string) (bool, error) { return false, nil }
				timeout := owner.cfg.RemoteLockTimeout.Duration
				h.mu.Lock()
				h.mu.remoteServices[source.serviceID].Value.time = time.Now().Add(-2 * timeout)
				clear(h.mu.remoteLockBinds)
				h.mu.Unlock()
				g := &owner.recovery
				sweep := func() {
					t.Helper()
					fences := make(map[string]timestamp.Timestamp)
					ids := h.getTimeoutRemoveTxn(make(map[string]struct{}), nil, fences, timeout)
					require.Contains(t, ids, id)
					require.False(t, fences[string(id)].IsEmpty())
					err := owner.unlockRemoteOrphan(ctx, id, fences[string(id)])
					if err != nil {
						require.ErrorIs(t, err, ErrLockTimeout)
					}
					require.Eventually(t, func() bool {
						g.mu.Lock()
						defer g.mu.Unlock()
						return g.workers == 0
					}, 3*time.Second, time.Millisecond)
				}
				var proof *recoveryProofClient
				if failure == "rpc" {
					proof = &recoveryProofClient{Client: owner.remote.client, timeouts: 2}
					owner.remote.client = proof
					defer func() { owner.remote.client = proof.Client }()
				}
				func() {
					switch failure {
					case "busy":
						txn := h.peekTxn(id).txn
						require.NotNil(t, txn)
						txn.Lock()
						defer txn.Unlock()
					case "full":
						g.pending = make(map[recoveryKey]struct{})
						for i := range maxPendingRecoveries {
							g.pending[recoveryKey{generation: uint64(i)}] = struct{}{}
						}
						defer clear(g.pending)
					}
					sweep()
				}()
				require.True(t, h.hasActiveTxn(id))
				// Advance the real cleanup path beyond retention before retrying.
				for range 2 {
					a.cleanCommitStateOnce(ctx, func(context.Context, string) (bool, [][]byte, error) { return false, nil, errActiveTxnOwnerAbsent }, 0)
				}
				require.False(t, a.HasInvalidService(source.serviceID))
				a.inactiveMu.RLock()
				retired := a.retiredEpoch[source.serviceID]
				a.inactiveMu.RUnlock()
				require.Zero(t, retired.epoch)
				// An idle worker only proves the attempt ended. As in the periodic
				// timeout loop, rediscover the holder and obtain a new fence on
				// every sweep until the holder is actually released.
				for h.hasActiveTxn(id) && ctx.Err() == nil {
					sweep()
				}
				if proof != nil {
					require.Greater(t, proof.attempts.Load(), int32(2), "release requires a real proof after both timeouts")
				}
				require.False(t, h.hasActiveTxn(id))
				_, err = owner.Lock(ctx, table, rows, []byte("writer"), ex)
				require.NoError(t, err)
				require.NoError(t, owner.Unlock(ctx, []byte("writer"), timestamp.Timestamp{}))
			}, func(c *Config) {
				c.EnableRemoteLocalProxy = true
				c.KeepBindDuration.Duration = time.Hour
				c.KeepRemoteLockDuration.Duration = time.Hour
			})
		})
	}
}

type recoveryProofClient struct {
	Client
	timeouts int32
	attempts atomic.Int32
	replied  atomic.Bool
}

func (c *recoveryProofClient) Send(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	if req.Method != pb.Method_CheckOrphan || req.CheckOrphan.RecoveryBind == nil {
		return c.Client.Send(ctx, req)
	}
	if c.attempts.Add(1) <= c.timeouts {
		return nil, context.DeadlineExceeded
	}
	resp, err := c.Client.Send(ctx, req)
	if err == nil {
		c.replied.Store(true)
	}
	return resp, err
}
