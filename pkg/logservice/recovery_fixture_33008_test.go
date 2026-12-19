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

package logservice

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission"
	"github.com/stretchr/testify/require"
)

func (l *store) isSkippedZombie(shardID, replicaID uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.mu.skippedZombies[zombieKey{shardID, replicaID}]
	return ok
}

// Give disk-backed voters room to process delayed ticks without repeatedly
// starting elections under instrumentation. Keep the phase deadlines fixed.
const recoveryRTTMillis = 200

func acquireRecoveryCluster(t *testing.T) {
	t.Helper()
	// This disk-backed three-store fixture needs an uninterrupted Raft quorum.
	// Share the embedded-cluster admission budget instead of competing with
	// pooled cluster startups, which can deliver several elections' worth of
	// queued ticks together under coverage. Keep the recovery deadline scoped
	// to the scenario, after admission, and release only after service cleanup.
	lease, err := clusteradmission.Acquire(t.Context(), clusteradmission.Exclusive)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lease.Release()) })
}

// waitForRecovery runs each probe synchronously so a timeout cannot leave a
// callback using a service after test cleanup has started.
// raftAttemptTimeout bounds one attempt of a probe that needs a Raft quorum
// round trip: a proposal, or a linearizable read such as a membership query.
// Dragonboat counts the deadline in ticks of RTTMillisecond (200ms in these
// tests), and a loaded runner delivers ticks in bursts. A few hundred
// milliseconds can then expire before the leader has written, replicated and
// applied an entry that does commit, on every attempt. A probe that fails
// fast, such as a proposal dropped for want of a leader, still retries at once.
const raftAttemptTimeout = 2 * time.Second

func waitForRecovery(t *testing.T, ctx context.Context, what string, timeout, attemptTimeout time.Duration, probe func(context.Context) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		attempt, stop := context.WithTimeout(ctx, attemptTimeout)
		ready := probe(attempt)
		stop()
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-ticker.C:
		}
	}
}

// Raft resolves NodeHost IDs through gossip. Start elections only after each
// test host has received the metadata for the other hosts.
func waitForRecoveryPeers(t *testing.T, ctx context.Context, services []*Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		missing := ""
		for _, service := range services {
			registry, ok := service.store.nh.GetNodeHostRegistry()
			if !ok {
				t.Fatal("gossip registry is disabled")
			}
			for _, peer := range services {
				if peer == service {
					continue
				}
				if _, ok := registry.GetMeta(peer.ID()); !ok {
					missing = fmt.Sprintf("%s cannot resolve %s", service.ID(), peer.ID())
					break
				}
			}
			if missing != "" {
				break
			}
		}
		if missing == "" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for recovery peers: %s: %v", missing, ctx.Err())
		case <-ticker.C:
		}
	}
}

// A pending local replica is omitted from heartbeats. Wait for the exact
// reporter and membership before using a heartbeat as the setup inventory.
func recoveryHeartbeat(t *testing.T, ctx context.Context, service *Service, shardID, replicaID uint64, members map[uint64]string) pb.LogStoreHeartbeat {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		hb := service.store.getHeartbeatMessage()
		for _, replica := range hb.Replicas {
			if replica.ShardID == shardID && replica.ReplicaID == replicaID && !replica.IsNonVoting && maps.Equal(replica.Replicas, members) {
				return hb
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s to report shard %d replica %d: %v; last heartbeat: %+v", service.ID(), shardID, replicaID, ctx.Err(), hb.Replicas)
		case <-ticker.C:
		}
	}
}
