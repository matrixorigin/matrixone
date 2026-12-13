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

package shardservice

import (
	"context"
	"errors"
	goruntime "runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/shard"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

const (
	waitTestTable  = uint64(1)
	waitTestLookup = 1 * time.Second
	waitTestSend   = 2 * time.Second
	waitTestLog    = 4 * time.Second
	waitTestIO     = 8 * time.Second
	waitTestEncode = 16 * time.Second
	waitTestDecode = 32 * time.Second
)

// waitTestStorage is a local replica whose steps take a known time. Its storage
// read reports its wait as the file service does.
type waitTestStorage struct {
	ShardStorage
	logErr, readErr error
}

func (s *waitTestStorage) Get(table uint64) (uint64, shard.ShardsMetadata, error) {
	return table, waitTestMetadata(), nil
}

func (s *waitTestStorage) WaitLogAppliedAt(context.Context, timestamp.Timestamp) error {
	time.Sleep(waitTestLog)
	return s.logErr
}

func (s *waitTestStorage) Read(ctx context.Context, _ shard.TableShard, _ int, _ shard.ReadParam, _ timestamp.Timestamp, _ *morpc.Buffer) ([]byte, error) {
	wait := fileservice.ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	time.Sleep(waitTestIO)
	wait.Stop(start)
	time.Sleep(waitTestEncode)
	return []byte("rows"), s.readErr
}

// waitTestClient cannot reach any replica, and answers a shard lookup.
type waitTestClient struct {
	morpc.MethodBasedClient[*shard.Request, *shard.Response]
}

func (waitTestClient) AsyncSend(context.Context, *shard.Request) (*morpc.Future, error) {
	time.Sleep(waitTestSend)
	return nil, moerr.NewBackendCannotConnectNoCtx()
}

func (waitTestClient) Send(context.Context, *shard.Request) (*shard.Response, error) {
	time.Sleep(waitTestLookup)
	return &shard.Response{GetShards: shard.GetShardsResponse{Shards: waitTestShards("local")}}, nil
}

func waitTestMetadata() shard.ShardsMetadata {
	return shard.ShardsMetadata{Policy: shard.Policy_Hash, ShardsCount: 1, Version: 1, MaxReplicaCount: 1, ShardIDs: []uint64{1}}
}

func waitTestShards(cn string) []shard.TableShard {
	return []shard.TableShard{{TableID: waitTestTable, ShardID: 1, Policy: shard.Policy_Hash, Version: 1,
		Replicas: []shard.ShardReplica{{ReplicaID: 1, State: shard.ReplicaState_Running, CN: cn, Version: 1}}}}
}

// A read waits for the shard lookup, for the connection, for the log of a local
// replica and for storage. Encoding by a local replica and decoding by the
// caller are work. The sleeps run on a fake clock, so the sums are exact.
func TestReadReportsOnlyBlockingAsWait(t *testing.T) {
	failure := errors.New("failed")
	for _, tc := range []struct {
		name    string
		cached  string // the CN of the cached replica; empty is no cache
		storage waitTestStorage
		want    time.Duration
		work    time.Duration
		err     error
	}{
		{"local replica", "local", waitTestStorage{},
			waitTestLog + waitTestIO, waitTestEncode + waitTestDecode, nil},
		{"shard lookup", "", waitTestStorage{},
			waitTestLookup + waitTestLog + waitTestIO, waitTestEncode + waitTestDecode, nil},
		{"unreachable replica moved here", "remote", waitTestStorage{},
			waitTestSend + waitTestLookup + waitTestLog + waitTestIO, waitTestEncode + waitTestDecode, nil},
		{"log wait fails", "local", waitTestStorage{logErr: failure},
			waitTestLog, 0, failure},
		{"local read fails", "local", waitTestStorage{readErr: failure},
			waitTestLog + waitTestIO, waitTestEncode, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &service{logger: runtime.DefaultRuntime().Logger(), storage: &tc.storage}
				s.cfg.ServiceID = "local"
				s.remote.client = waitTestClient{}
				s.remote.pool = morpc.NewMessagePool(
					func() *shard.Request { return &shard.Request{} },
					func() *shard.Response { return &shard.Response{} },
				)
				s.cache.allocate.Store(&allocatedCache{values: waitTestShards("local")})
				cache := newReadCache()
				if tc.cached != "" {
					cache.addShards(waitTestTable, waitTestMetadata(), waitTestShards(tc.cached))
				}
				s.cache.read.Store(cache)

				ctx, tracker := fileservice.WithReadWaitTracking(t.Context())
				start := time.Now()
				err := s.Read(ctx, ReadRequest{TableID: waitTestTable, Apply: func([]byte) { time.Sleep(waitTestDecode) }}, DefaultOptions)
				require.ErrorIs(t, err, tc.err)
				require.Equal(t, tc.want, tracker.Elapsed())
				require.Equal(t, tc.want+tc.work, time.Since(start))
			})
		})
	}
}

// waitingForReadResponse reports whether a goroutine in service.Read is inside
// Future.Get for a remote replica's response, so its wait interval has started.
// Only the stack shows this. The shard lookup also waits for a response.
func waitingForReadResponse() bool {
	buf := make([]byte, 1<<20)
	n := goruntime.Stack(buf, true)
	for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(stack, "shardservice.(*service).Read") &&
			strings.Contains(stack, "morpc.(*Future).Get(") &&
			!strings.Contains(stack, "shardservice.(*service).locateShards(") {
			return true
		}
	}
	return false
}

// The wait of a remote read lasts until the response arrives. Decoding it is
// not part of it. This test uses real RPCs and so the real clock: it releases
// the response only after it sees the reader wait, and compares the tracker with
// times measured inside that wait, so a slow scheduler cannot fail it.
func TestRemoteReadReportsOnlyResponseAsWait(t *testing.T) {
	runServicesTest(
		t,
		"cn1,cn2",
		func(ctx context.Context, _ *server, services []*service) {
			s1, s2 := services[0], services[1]
			mustAddTestShards(t, ctx, s1, waitTestTable, 2, 1, s2)
			waitReplicaCount(waitTestTable, s1, 1)
			waitReplicaCount(waitTestTable, s2, 1)

			// The remote replica cannot answer until its log reaches the read.
			remote := s2.storage.(*MemShardStorage)
			options := DefaultOptions.ReadAt(newTestTimestamp(2)).Shard(s2.getAllocatedShards()[0].ShardID)

			ctx, tracker := fileservice.WithReadWaitTracking(ctx)
			var decodeStarts []time.Duration // the reported wait at each callback
			done := make(chan error, 1)
			go func() {
				done <- s1.Read(ctx, ReadRequest{TableID: waitTestTable, Apply: func([]byte) {
					decodeStarts = append(decodeStarts, tracker.Elapsed())
					time.Sleep(time.Millisecond)
				}}, options)
			}()
			for !waitingForReadResponse() {
				select {
				case err := <-done:
					require.FailNow(t, "the read ended before it waited for the response", "%v", err)
				case <-time.After(time.Millisecond):
				}
			}

			beforeResponse, blocked := tracker.Elapsed(), time.Now()
			time.Sleep(time.Millisecond)
			held := time.Since(blocked)
			remote.waiter.NotifyLatestCommitTS(newTestTimestamp(3))

			require.NoError(t, <-done)
			require.Len(t, decodeStarts, 1)
			require.GreaterOrEqual(t, decodeStarts[0]-beforeResponse, held)
			require.Equal(t, decodeStarts[0], tracker.Elapsed())
		},
		nil,
	)
}
