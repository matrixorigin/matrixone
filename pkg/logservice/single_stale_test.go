// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logservice

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

// A stale gossip reply and an unavailable peer must not suppress a persisted voter.
func TestRestartKeepsLiveReplicaWithOneStaleReply(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	// Registered after leaktest, so every service closes before the leak check.
	f := newZombieFixture(t)
	defer f.closeAll()
	s1, s2, s3, cfg1, cfg2, cfg3 := buildZombieClusterWith(t, logger, f.add)
	peers := map[uint64]dragonboat.Target{1: s1.ID(), 2: s2.ID(), 3: s3.ID()}
	for i, s := range []*Service{s1, s2, s3} {
		require.NoError(t, s.store.startReplica(1, uint64(i+1), peers, false))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var membership *dragonboat.Membership
	require.Eventually(t, func() bool {
		var err error
		membership, err = s1.store.nh.SyncGetShardMembership(ctx, 1)
		return err == nil && len(membership.Nodes) == 3
	}, 5*time.Second, 20*time.Millisecond)
	require.Contains(t, membership.Nodes, uint64(3), "replica 3 is a committed voting member")
	f.close(s3)

	original := getShardMembershipFn
	defer func() { getShardMembershipFn = original }()
	getShardMembershipFn = func(_ context.Context, _, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		if shardID == hakeeper.DefaultHAKeeperShardID {
			return map[uint64]string{1: cfg1.LogServiceServiceAddr(), 2: cfg2.LogServiceServiceAddr(), 3: cfg3.LogServiceServiceAddr()}, 1, true, nil
		}
		if address == cfg1.LogServiceServiceAddr() {
			// Gossip has not yet delivered replica 3's membership entry.
			return map[uint64]string{1: cfg1.LogServiceServiceAddr(), 2: cfg2.LogServiceServiceAddr()}, 1, true, nil
		}
		return nil, 0, false, context.DeadlineExceeded
	}
	s3b := f.restart(cfg3, logger)

	require.False(t, s3b.store.isSkippedZombie(1, 3))

	require.Eventually(t, func() bool {
		_, active := s3b.store.startedReplicaIDs()[1][3]
		return active
	}, 5*time.Second, 20*time.Millisecond)
	stillCommitted, err := s1.store.nh.SyncGetShardMembership(ctx, 1)
	require.NoError(t, err)
	require.Contains(t, stillCommitted.Nodes, uint64(3))
}

// A configured address is only a discovery seed. If that seed's gossip view
// omits a persisted HAKeeper voter while another reported voter is down, the
// restarting voter must run so the two available voters can regain quorum.
func TestHAKeeperRestartWithSingleStaleSeedRegainsQuorum(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	// Registered after leaktest, so every service closes before the leak check.
	f := newZombieFixture(t)
	defer f.closeAll()
	s1, s2, s3, cfg1, cfg2, cfg3 := buildZombieClusterWith(t, logger, f.add)
	waitLeader(t, []*store{s1.store, s2.store, s3.store}, 10*time.Second)
	transferLeaderTo(t, s2.store, 2)
	f.close(s3)
	f.close(s1)

	cfg3.HAKeeperClientConfig.ServiceAddresses = []string{cfg2.LogServiceServiceAddr()}
	original := getShardMembershipFn
	defer func() { getShardMembershipFn = original }()
	getShardMembershipFn = func(_ context.Context, _, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		require.Equal(t, hakeeper.DefaultHAKeeperShardID, shardID)
		if address == cfg2.LogServiceServiceAddr() {
			return map[uint64]string{
				1: cfg1.LogServiceServiceAddr(),
				2: cfg2.LogServiceServiceAddr(),
			}, 1, true, nil
		}
		require.Equal(t, cfg1.LogServiceServiceAddr(), address)
		return nil, 0, false, context.DeadlineExceeded
	}
	s3b := f.restart(cfg3, logger)
	getShardMembershipFn = original
	require.False(t, s3b.store.isSkippedZombie(hakeeper.DefaultHAKeeperShardID, 3))

	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := s2.store.getCheckerStateWithContext(ctx)
		return err == nil
	}, 10*time.Second, 100*time.Millisecond, "voters 2 and 3 should restore HAKeeper reads")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const storeID = "post-restart-tn"
	_, err := s2.store.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: storeID})
	require.NoError(t, err)
	state, err := s3b.store.getCheckerStateWithContext(ctx)
	require.NoError(t, err)
	require.Contains(t, state.TNState.Stores, storeID)
}

// Control for the tests above: when Raft really removed the data replica, the
// same single stale reply must still keep the retired replica stopped.
func TestRestartSkipsDataReplicaRemovedFromRaft(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	// Registered after leaktest, so every service closes before the leak check.
	f := newZombieFixture(t)
	defer f.closeAll()
	s1, s2, s3, cfg1, cfg2, cfg3 := buildZombieClusterWith(t, logger, f.add)
	peers := map[uint64]dragonboat.Target{1: s1.ID(), 2: s2.ID(), 3: s3.ID()}
	for i, s := range []*Service{s1, s2, s3} {
		require.NoError(t, s.store.startReplica(1, uint64(i+1), peers, false))
	}
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		membership, err := s1.store.nh.SyncGetShardMembership(ctx, 1)
		return err == nil && len(membership.Nodes) == 3
	}, 5*time.Second, 20*time.Millisecond)
	f.close(s3)

	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		membership, err := s1.store.nh.SyncGetShardMembership(ctx, 1)
		if err != nil {
			return false
		}
		if _, present := membership.Nodes[3]; !present {
			return true
		}
		_ = s1.store.nh.SyncRequestDeleteReplica(ctx, 1, 3, membership.ConfigChangeID)
		return false
	}, 10*time.Second, 100*time.Millisecond, "replica 3 should be removed from Raft")

	original := getShardMembershipFn
	defer func() { getShardMembershipFn = original }()
	getShardMembershipFn = func(_ context.Context, _, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		if shardID == hakeeper.DefaultHAKeeperShardID {
			return map[uint64]string{1: cfg1.LogServiceServiceAddr(), 2: cfg2.LogServiceServiceAddr(), 3: cfg3.LogServiceServiceAddr()}, 1, true, nil
		}
		if address == cfg1.LogServiceServiceAddr() {
			return map[uint64]string{1: cfg1.LogServiceServiceAddr(), 2: cfg2.LogServiceServiceAddr()}, 1, true, nil
		}
		return nil, 0, false, context.DeadlineExceeded
	}
	s3b := f.restart(cfg3, logger)

	require.True(t, s3b.store.isSkippedZombie(1, 3), "a replica removed from Raft must stay stopped")
	_, active := s3b.store.startedReplicaIDs()[1][3]
	require.False(t, active)
}

// A replacement leaves the removed replica's record next to the new one. If a
// later restart cannot confirm the removal because another voter is down, the
// store must resume only the replica it started last so the surviving voter
// and the replacement regain quorum. Replica IDs do not give that order: each
// HAKeeper leader allocates from its own cached range, so a replacement can
// get a smaller ID than the replica it replaces (3 -> 30 -> 4).
func TestRestartResumesNewestLocalReplica(t *testing.T) {
	for _, shardID := range []uint64{hakeeper.DefaultHAKeeperShardID, 1} {
		for _, replacements := range [][]uint64{{4}, {30, 4}} {
			name := fmt.Sprintf("shard-%d/replace-3", shardID)
			for _, id := range replacements {
				name += fmt.Sprintf("-%d", id)
			}
			t.Run(name, func(t *testing.T) {
				testRestartResumesNewestLocalReplica(t, shardID, replacements)
			})
		}
	}
}

func testRestartResumesNewestLocalReplica(t *testing.T, shardID uint64, replacements []uint64) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	// Registered after leaktest, so every service closes before the leak check.
	f := newZombieFixture(t)
	defer f.closeAll()
	s1, s2, s3, cfg1, _, cfg3 := buildZombieClusterWith(t, logger, f.add)
	store3 := s3.ID()
	peers := map[uint64]dragonboat.Target{1: s1.ID(), 2: s2.ID(), 3: store3}
	if shardID != hakeeper.DefaultHAKeeperShardID {
		for i, s := range []*Service{s1, s2, s3} {
			require.NoError(t, s.store.startReplica(shardID, uint64(i+1), peers, false))
		}
	}
	membership := func(s *Service) (*dragonboat.Membership, error) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return s.store.nh.SyncGetShardMembership(ctx, shardID)
	}
	require.Eventually(t, func() bool {
		m, err := membership(s1)
		return err == nil && len(m.Nodes) == 3
	}, 10*time.Second, 50*time.Millisecond)

	// Gossip may still list a removed replica; report the current view so a
	// restart probes it, and let the live quorum confirm the removal.
	original := getShardMembershipFn
	defer func() { getShardMembershipFn = original }()
	current := map[uint64]string{1: s1.ID(), 2: s2.ID(), 3: store3}
	view := func(querying uint64) map[uint64]string {
		if querying != shardID {
			return map[uint64]string{1: s1.ID(), 2: s2.ID(), 3: store3}
		}
		return maps.Clone(current)
	}
	replaced := make([]uint64, 0, len(replacements))
	active := uint64(3)
	store3Svc := s3
	for _, next := range replacements {
		f.close(store3Svc)
		// Replace the active replica on store 3 with the next ID.
		require.Eventually(t, func() bool {
			m, err := membership(s1)
			if err != nil {
				return false
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, present := m.Nodes[active]; present {
				_ = s1.store.nh.SyncRequestDeleteReplica(ctx, shardID, active, m.ConfigChangeID)
				return false
			}
			if _, present := m.Nodes[next]; !present {
				_ = s1.store.nh.SyncRequestAddReplica(ctx, shardID, next, store3, m.ConfigChangeID)
				return false
			}
			return true
		}, 10*time.Second, 100*time.Millisecond, "replica %d should be replaced by replica %d", active, next)
		replaced = append(replaced, active)
		delete(current, active)
		current[next] = store3
		active = next

		getShardMembershipFn = func(_ context.Context, _, _ string, querying uint64) (map[uint64]string, uint64, bool, error) {
			return view(querying), 1, true, nil
		}
		s3b := f.restart(cfg3, logger)
		store3Svc = s3b
		getShardMembershipFn = original
		for _, id := range replaced {
			require.True(t, s3b.store.isSkippedZombie(shardID, id), "a quorum confirms replica %d was removed", id)
		}
		if shardID == hakeeper.DefaultHAKeeperShardID {
			require.NoError(t, s3b.store.startHAKeeperReplica(next, nil, true))
		} else {
			require.NoError(t, s3b.store.startReplica(shardID, next, nil, true))
		}
		require.Eventually(t, func() bool {
			m, err := membership(s3b)
			if err != nil {
				return false
			}
			_, present := m.Nodes[next]
			return present
		}, 10*time.Second, 50*time.Millisecond, "replica %d should join", next)
	}
	f.close(store3Svc)
	f.close(s2)

	// Voter 2 is down, so no peer can confirm that the older replicas were
	// removed.
	getShardMembershipFn = func(_ context.Context, _, address string, querying uint64) (map[uint64]string, uint64, bool, error) {
		if address != cfg1.LogServiceServiceAddr() {
			return nil, 0, false, context.DeadlineExceeded
		}
		return view(querying), 1, true, nil
	}
	s3c := f.restart(cfg3, logger)
	getShardMembershipFn = original

	for _, id := range replaced {
		require.True(t, s3c.store.isSkippedZombie(shardID, id), "superseded replica %d must stay stopped", id)
		_, running := s3c.store.startedReplicaIDs()[shardID][id]
		require.False(t, running)
	}
	require.False(t, s3c.store.isSkippedZombie(shardID, active))
	require.Eventually(t, func() bool {
		m, err := membership(s1)
		if err != nil {
			return false
		}
		_, present := m.Nodes[active]
		return present
	}, 10*time.Second, 100*time.Millisecond, "voter 1 and replica %d should regain quorum", active)
	require.Eventually(t, func() bool {
		_, running := s3c.store.startedReplicaIDs()[shardID][active]
		return running
	}, 5*time.Second, 20*time.Millisecond)
}

// zombieFixture owns every service a restart test starts. Each service is
// registered as soon as NewService returns it. An explicit close records the
// release before checking its result, and closeAll attempts every outstanding
// close, reporting failures without stopping, so one failed close or assertion
// cannot leak the remaining services.
type zombieFixture struct {
	t    *testing.T
	svcs []*Service
	open []bool
	fss  []vfs.FS
}

func newZombieFixture(t *testing.T) *zombieFixture {
	return &zombieFixture{t: t}
}

func (f *zombieFixture) add(s *Service, fs vfs.FS) {
	f.svcs = append(f.svcs, s)
	f.open = append(f.open, true)
	for _, known := range f.fss {
		if known == fs {
			return
		}
	}
	f.fss = append(f.fss, fs)
}

func (f *zombieFixture) close(s *Service) {
	f.t.Helper()
	for i, owned := range f.svcs {
		if owned == s && f.open[i] {
			f.open[i] = false
			require.NoError(f.t, s.Close())
			return
		}
	}
	f.t.Fatalf("service %s is not open in this fixture", s.ID())
}

func (f *zombieFixture) restart(cfg Config, zlog *zap.Logger) *Service {
	f.t.Helper()
	s := restartService3(f.t, cfg, zlog)
	f.add(s, cfg.FS)
	return s
}

func (f *zombieFixture) closeAll() {
	for i, s := range f.svcs {
		if f.open[i] {
			f.open[i] = false
			if err := s.Close(); err != nil {
				f.t.Errorf("close service %d: %v", i, err)
			}
		}
	}
	for _, fs := range f.fss {
		vfs.ReportLeakedFD(fs, f.t)
	}
}
