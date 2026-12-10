// Copyright 2021 - 2022 Matrix Origin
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
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func TestRequestHeartbeatCoalescesBeforeWorker(t *testing.T) {
	service := &Service{heartbeatC: make(chan struct{}, 1)}
	service.requestHeartbeat()
	service.requestHeartbeat()

	select {
	case <-service.heartbeatC:
	default:
		t.Fatal("heartbeat request was not retained")
	}
	select {
	case <-service.heartbeatC:
		t.Fatal("heartbeat requests were not coalesced")
	default:
	}
}

func TestBackgroundTickAndHeartbeat(t *testing.T) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			defer leaktest.AfterTest(t)()
			cfg := DefaultConfig()
			cfg.UUID = uuid.New().String()
			cfg.FS = vfs.NewStrictMem()
			cfg.DeploymentID = 1
			cfg.RTTMillisecond = 5
			cfg.DataDir = "data-1"
			cfg.LogServicePort = 9002
			cfg.RaftPort = 9000
			cfg.GossipPort = 9001
			// below is an unreachable address intentionally set
			cfg.GossipSeedAddresses = []string{"127.0.0.1:9010"}
			cfg.HeartbeatInterval.Duration = 5 * time.Millisecond
			cfg.HAKeeperTickInterval.Duration = 5 * time.Millisecond
			cfg.HAKeeperClientConfig.ServiceAddresses = []string{"127.0.0.1:9002"}

			runtime.SetupServiceBasedRuntime(cfg.UUID, rt)

			service, err := NewService(
				cfg,
				newFS(),
				nil,
				WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
					return true
				}),
			)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, service.Close())
			}()
			peers := make(map[uint64]dragonboat.Target)
			peers[1] = service.ID()
			require.NoError(t, service.store.startHAKeeperReplica(1, peers, false))

			for i := 0; i < 500; i++ {
				done := true
				state, err := service.store.getCheckerState()
				require.NoError(t, err)
				if state.Tick < 10 {
					done = false
				}
				si, ok := state.LogState.Stores[service.ID()]
				if !ok {
					done = false
				} else {
					if si.Tick < 10 {
						done = false
					}
				}
				if done {
					return
				} else {
					time.Sleep(5 * time.Millisecond)
				}
			}
			t.Fatalf("failed to tick/heartbeat")
		},
	)
}

func TestHandleKillZombie(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		has, err := hasMetadataRec(s.store.cfg.DataDir, logMetadataFilename, 1, 1, s.store.cfg.FS)
		require.NoError(t, err)
		assert.True(t, has)

		cmd := pb.ScheduleCommand{
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.KillZombie,
				Replica: pb.Replica{
					ShardID:   1,
					ReplicaID: 1,
				},
			},
		}
		mustHaveReplica(t, s.store, 1, 1)
		s.handleCommands([]pb.ScheduleCommand{cmd})
		assert.False(t, hasReplica(s.store, 1, 1))

		has, err = hasMetadataRec(s.store.cfg.DataDir, logMetadataFilename, 1, 1, s.store.cfg.FS)
		require.NoError(t, err)
		assert.False(t, has)
	}
	runServiceTest(t, false, true, fn)
}

func TestHandleStartReplica(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cmd := pb.ScheduleCommand{
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StartReplica,
				Replica: pb.Replica{
					ShardID:   1,
					ReplicaID: 1,
				},
				InitialMembers: map[uint64]string{1: s.ID()},
			},
		}
		cmd.UUID, cmd.ConfigChange.Replica.UUID = s.ID(), s.ID()
		s.handleCommands([]pb.ScheduleCommand{cmd})
		cmd.UUID, cmd.ConfigChange.Replica.UUID = s.ID(), s.ID()
		s.handleCommands([]pb.ScheduleCommand{cmd}) // Retry before the next report.
		mustHaveReplica(t, s.store, 1, 1)

		has, err := hasMetadataRec(s.store.cfg.DataDir, logMetadataFilename, 1, 1, s.store.cfg.FS)
		require.NoError(t, err)
		assert.True(t, has)
	}
	runServiceTest(t, false, false, fn)
}

func TestHandleStartReplicaRecoversInterruptedExport(t *testing.T) {
	runServiceTest(t, false, false, func(t *testing.T, s *Service) {
		const shardID, replicaID = uint64(1), uint64(1)
		mgr := s.store.snapshotMgr
		fs := mgr.cfg.FS
		nid := nodeID{shardID: shardID, replicaID: replicaID}
		testPrepareSnapshot(t, mgr, nid, 100)
		testPrepareSnapshot(t, mgr, nid, 200)
		testPrepareSnapshot(t, mgr, nid, 300)
		complete := mgr.snapshotPath(nid, 100)
		tombstone := mgr.snapshotPath(nid, 200) + "-1.removing"
		require.NoError(t, fs.Rename(mgr.snapshotPath(nid, 200), tombstone))
		batch := fs.PathJoin(mgr.exportPath(shardID, replicaID), generatingCleanupBatch)
		require.NoError(t, fs.MkdirAll(batch, defaultExportedDirMode))
		abandoned := mgr.snapshotPath(nid, 300)
		require.NoError(t, fs.Rename(abandoned, fs.PathJoin(batch, fs.PathBase(abandoned)+"-1.generating")))
		require.False(t, mgr.NeedsFailedExportCleanup(shardID, replicaID))

		s.handleCommands([]pb.ScheduleCommand{{
			UUID: s.ID(),
			ConfigChange: &pb.ConfigChange{
				ChangeType:     pb.StartReplica,
				Replica:        pb.Replica{UUID: s.ID(), ShardID: shardID, ReplicaID: replicaID},
				InitialMembers: map[uint64]string{replicaID: s.ID()},
			},
		}})

		mustHaveReplica(t, s.store, shardID, replicaID)
		_, err := fs.Stat(batch)
		require.ErrorIs(t, err, os.ErrNotExist)
		_, err = fs.Stat(tombstone)
		require.ErrorIs(t, err, os.ErrNotExist)
		_, err = fs.Stat(complete)
		require.NoError(t, err)
		require.Equal(t, uint64(100), mgr.NewestIndex(shardID, replicaID))
	})
}

func TestHandleAddNonVotingReplica(t *testing.T) {
	store1, store2, err := getTestStores()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store1.close())
		require.NoError(t, store2.close())
	}()

	service1 := Service{
		store:   store1,
		runtime: runtime.DefaultRuntime(),
	}
	cmd := pb.ScheduleCommand{
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.AddNonVotingReplica,
			Replica: pb.Replica{
				UUID:      uuid.New().String(),
				ShardID:   1,
				ReplicaID: 3,
				Epoch:     2,
			},
		},
	}
	service1.handleCommands([]pb.ScheduleCommand{cmd})
	service1.handleCommands([]pb.ScheduleCommand{cmd}) // Ordered epoch rejects a repeated membership mutation.
	count, ok := checkReplicaCount(store1, 1)
	require.True(t, ok)
	assert.Equal(t, 2, count)
	count, ok = checkNonVotingReplicaCount(store1, 1)
	require.True(t, ok)
	assert.Equal(t, 1, count)
}

func TestHandleStartNonVotingReplica(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		var cfg Config
		genCfg := func() Config {
			cfg = getStoreTestConfig()
			gPort := getTestGossipPort()
			cfg.GossipAddress = fmt.Sprintf("0.0.0.0:%d", gPort)
			cfg.GossipSeedAddresses = []string{getTestGossipAddress(gPort)}
			cfg.GossipPort = getTestGossipPort()
			cfg.GossipSeedAddresses = []string{
				s.store.cfg.GossipAddress,
				getTestGossipAddress(cfg.GossipPort),
			}
			cfg.RaftAddress = getTestRaftAddress()
			svcPort := getTestServicePort()
			cfg.ServiceListenAddress = fmt.Sprintf("0.0.0.0:%d", svcPort)
			cfg.ServiceAddress = getTestServiceAddress(svcPort)
			return cfg
		}
		newStore, err := getTestStore(genCfg, false, nil)
		assert.NoError(t, err)
		defer func() {
			assert.NoError(t, newStore.close())
		}()
		newService := Service{
			store:   newStore,
			runtime: runtime.DefaultRuntime(),
		}

		cmd := pb.ScheduleCommand{
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.AddNonVotingReplica,
				Replica: pb.Replica{
					UUID:      newService.ID(),
					ShardID:   1,
					ReplicaID: 100,
					Epoch:     1,
				},
			},
		}
		s.handleCommands([]pb.ScheduleCommand{cmd})
		count, ok := checkReplicaCount(s.store, 1)
		require.True(t, ok)
		assert.Equal(t, 1, count)
		count, ok = checkNonVotingReplicaCount(s.store, 1)
		require.True(t, ok)
		assert.Equal(t, 1, count)

		cmd = pb.ScheduleCommand{
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StartNonVotingReplica,
				Replica: pb.Replica{
					UUID:      newService.ID(),
					ShardID:   1,
					ReplicaID: 100,
				},
			},
		}
		cmd.UUID = newService.ID()
		newService.handleCommands([]pb.ScheduleCommand{cmd})
		mustHaveNonVotingReplica(t, s.store, 1, 100)
		has, err := hasMetadataRec(s.store.cfg.DataDir, logMetadataFilename, 1, 100, newStore.cfg.FS)
		require.NoError(t, err)
		assert.True(t, has)
	}
	runServiceTest(t, false, true, fn)
}

func TestHandleStopReplica(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cmd := pb.ScheduleCommand{
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StartReplica,
				Replica: pb.Replica{
					ShardID:   1,
					ReplicaID: 1,
				},
				InitialMembers: map[uint64]string{1: s.ID()},
			},
		}
		cmd.UUID, cmd.ConfigChange.Replica.UUID = s.ID(), s.ID()
		s.handleCommands([]pb.ScheduleCommand{cmd})
		mustHaveReplica(t, s.store, 1, 1)

		cmd = pb.ScheduleCommand{
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StopReplica,
				Replica: pb.Replica{
					ShardID:   1,
					ReplicaID: 1,
				},
			},
		}
		s.handleCommands([]pb.ScheduleCommand{cmd})
		assert.False(t, hasReplica(s.store, 1, 1))

		has, err := hasMetadataRec(s.store.cfg.DataDir, logMetadataFilename, 1, 1, s.store.cfg.FS)
		require.NoError(t, err)
		assert.True(t, has)
	}
	runServiceTest(t, false, false, fn)
}

func TestHandleAddReplica(t *testing.T) {
	store1, store2, err := getTestStores()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store1.close())
		require.NoError(t, store2.close())
	}()

	service1 := Service{
		store:   store1,
		runtime: runtime.DefaultRuntime(),
	}
	cmd := pb.ScheduleCommand{
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.AddReplica,
			Replica: pb.Replica{
				UUID:      uuid.New().String(),
				ShardID:   1,
				ReplicaID: 3,
				Epoch:     2,
			},
		},
	}
	service1.handleCommands([]pb.ScheduleCommand{cmd})
	service1.handleCommands([]pb.ScheduleCommand{cmd}) // Ordered epoch rejects a repeated membership mutation.
	count, ok := checkReplicaCount(store1, 1)
	require.True(t, ok)
	assert.Equal(t, 3, count)
}

func TestHandleRemoveReplica(t *testing.T) {
	store1, store2, err := getTestStores()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store1.close())
		require.NoError(t, store2.close())
	}()

	service1 := Service{
		store:   store1,
		runtime: runtime.DefaultRuntime(),
	}
	cmd := pb.ScheduleCommand{
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.RemoveReplica,
			Replica: pb.Replica{
				ShardID:   1,
				ReplicaID: 2,
				Epoch:     2,
			},
		},
	}
	service1.handleCommands([]pb.ScheduleCommand{cmd})
	service1.handleCommands([]pb.ScheduleCommand{cmd}) // Ordered epoch rejects a repeated membership mutation.
	count, ok := checkReplicaCount(store1, 1)
	require.True(t, ok)
	assert.Equal(t, 1, count)
}

func checkReplicaCount(s *store, shardID uint64) (int, bool) {
	hb := s.getHeartbeatMessage()
	for _, info := range hb.Replicas {
		if info.ShardID == shardID {
			return len(info.Replicas), true
		}
	}
	return 0, false
}

func checkNonVotingReplicaCount(s *store, shardID uint64) (int, bool) {
	hb := s.getHeartbeatMessage()
	for _, info := range hb.Replicas {
		if info.ShardID == shardID {
			return len(info.NonVotingReplicas), true
		}
	}
	return 0, false
}

func TestServiceAddLogShard(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cmd := pb.ScheduleCommand{
			AddLogShard: &pb.AddLogShard{
				ShardID: 10,
			},
		}
		s.handleCommands([]pb.ScheduleCommand{cmd})

		req := pb.Request{
			Method: pb.GET_CLUSTER_STATE,
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		resp := s.handleGetCheckerState(ctx, req)
		assert.Equal(t, uint32(moerr.Ok), resp.ErrorCode)
		assert.NotEmpty(t, resp.CheckerState)
		assert.Equal(t, 1, len(resp.CheckerState.LogState.Shards))
		_, ok := resp.CheckerState.LogState.Shards[10]
		assert.True(t, ok)
	}
	runServiceTest(t, true, true, fn)
}

func TestServiceBootstrapShard(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getServiceTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	service, err := NewServiceWithRetry(genCfg,
		newFS(),
		nil,
		WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
			return true
		}),
	)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, service.Close())
	}()

	cmd := pb.ScheduleCommand{
		UUID:        service.ID(),
		ServiceType: pb.LogService,
		BootstrapShard: &pb.BootstrapShard{
			ShardID:   1,
			ReplicaID: 100,
			InitialMembers: map[uint64]string{
				100: service.ID(),
			},
		},
	}
	service.handleCommands([]pb.ScheduleCommand{cmd})
	service.handleCommands([]pb.ScheduleCommand{cmd}) // Same initial members and replica ID.

	testServiceAddress := cfg.LogServiceServiceAddr()
	done := false
	for i := 0; i < 1000; i++ {
		si, ok, err := GetShardInfo("", testServiceAddress, 1)
		if err != nil || !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		done = true
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, uint64(100), si.ReplicaID)
		addr, ok := si.Replicas[si.ReplicaID]
		assert.True(t, ok)
		assert.Equal(t, testServiceAddress, addr)
		break
	}
	if !done {
		t.Fatalf("failed to get shard info")
	}
}

func Test_heartbeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()

	srv := &Service{
		runtime: runtime.DefaultRuntime(),
	}
	srv.cfg.HAKeeperClientConfig.ServiceAddresses = []string{"wrong address"}
	srv.heartbeat(ctx)
}

func TestCheckReplicaHealth(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// no tn shard yet.
		s.checkReplicaHealth(ctx)

		peers := map[uint64]dragonboat.Target{100: s.ID()}
		require.NoError(t, s.store.startReplica(firstLogShardID, 100, peers, false))
		require.Eventually(t, func() bool {
			_, _, ok, err := s.store.nh.GetLeaderID(firstLogShardID)
			return err == nil && ok
		}, 5*time.Second, 10*time.Millisecond)

		req := pb.Request{
			Method: pb.TN_HEARTBEAT,
			TNHeartbeat: &pb.TNStoreHeartbeat{
				UUID: uuid.NewString(),
				Shards: []pb.TNShardInfo{
					{
						ShardID:   2,
						ReplicaID: 100,
					},
				},
			},
		}
		s.handleTNHeartbeat(ctx, req)
		v2.LogServiceReplicaHealthGauge.Set(1)
		s.checkReplicaHealth(ctx)
		require.Equal(t, float64(0), testutil.ToFloat64(v2.LogServiceReplicaHealthGauge))

		req = pb.Request{
			Method: pb.LOG_HEARTBEAT,
			LogHeartbeat: &pb.LogStoreHeartbeat{
				UUID: s.ID(),
				Replicas: []pb.LogReplicaInfo{
					{
						LogShardInfo: pb.LogShardInfo{
							ShardID: firstLogShardID,
							Replicas: map[uint64]string{
								100: s.ID(),
							},
						},
					},
				},
			},
		}
		s.handleLogHeartbeat(ctx, req)
		s.checkReplicaHealth(ctx)
		require.Equal(t, float64(1), testutil.ToFloat64(v2.LogServiceReplicaHealthGauge))
	}
	runServiceTest(t, true, true, fn)
}
