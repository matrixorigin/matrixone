// Copyright 2024 Matrix Origin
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

package embed

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

var _ logservice.CNHAKeeperClient = new(testHAKClient)

type testHAKClient struct {
	cfg *cnservice.Config
	mod int
	cnt int

	deadline   time.Time
	closeCount int
	closeErr   error
}

func (client *testHAKClient) Close() error {
	client.closeCount++
	return client.closeErr
}

func (client *testHAKClient) AllocateID(ctx context.Context) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) AllocateIDByKeyWithBatch(ctx context.Context, key string, batch uint64) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	client.deadline, _ = ctx.Deadline()
	cd := pb.ClusterDetails{
		TNStores: []pb.TNStore{
			{
				Shards: []pb.TNShardInfo{
					{},
				},
			},
		},
	}
	if client.mod == 2 {
		client.cnt++
		if client.cnt == 1 {
			return cd, nil
		} else if client.cnt == 2 {
			return cd, context.DeadlineExceeded
		} else if client.cnt == 3 {
			return cd, moerr.NewInternalErrorNoCtx("return_err")
		} else {
			return cd, nil
		}
	}

	return cd, nil
}

func (client *testHAKClient) GetClusterState(ctx context.Context) (pb.CheckerState, error) {
	client.deadline, _ = ctx.Deadline()
	cs := pb.CheckerState{
		CNState: pb.CNState{
			Stores: make(map[string]pb.CNStoreInfo),
		},
		State: pb.HAKeeperRunning,
	}
	if client.mod == 1 {
		client.cnt++
		if client.cnt == 1 {
			return cs, nil
		} else if client.cnt == 2 {
			return cs, context.DeadlineExceeded
		} else {
			return cs, moerr.NewInternalErrorNoCtx("return_err")
		}
	}

	return cs, nil
}

func (client *testHAKClient) CheckLogServiceHealth(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) GetBackupData(ctx context.Context) ([]byte, error) {
	//TODO implement me
	panic("implement me")
}

func (*testHAKClient) UpdateGCReader(context.Context, pb.GCReaderUpdate) error { return nil }

func (client *testHAKClient) SendCNHeartbeat(ctx context.Context, hb pb.CNStoreHeartbeat) (pb.CommandBatch, error) {
	return pb.CommandBatch{}, moerr.NewInternalErrorNoCtx("return_err")
}

func (client *testHAKClient) UpdateNonVotingReplicaNum(ctx context.Context, num uint64) error {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) UpdateNonVotingLocality(ctx context.Context, locality pb.Locality) error {
	//TODO implement me
	panic("implement me")
}

func Test_waitHAKeeperRunningLocked(t *testing.T) {
	conf := &cnservice.Config{}
	client := &testHAKClient{
		cfg: conf,
		mod: 1,
		cnt: 0,
	}

	op := &operator{}

	err := op.waitHAKeeperRunningLocked(client)
	assert.NoError(t, err)

	err = op.waitHAKeeperRunningLocked(client)
	assert.Error(t, err)

	err = op.waitHAKeeperRunningLocked(client)
	assert.Error(t, err)
}

func TestClusterReadinessDeadlines(t *testing.T) {
	for _, tc := range []struct {
		testing                bool
		hakeeper, shard, retry time.Duration
	}{
		{false, 2 * time.Minute, 30 * time.Second, time.Second},
		{true, 5 * time.Minute, 5 * time.Minute, 100 * time.Millisecond},
	} {
		op := &operator{testing: tc.testing}
		assert.Equal(t, tc.retry, op.readinessRetryInterval())
		op.reset.logger = logutil.GetPanicLogger()
		check := func(wait func(logservice.CNHAKeeperClient) error, budget time.Duration) {
			t.Helper()
			client := &testHAKClient{}
			start := time.Now()
			assert.NoError(t, wait(client))
			assert.WithinRange(t, client.deadline, start.Add(budget), time.Now().Add(budget))
		}
		check(op.waitHAKeeperRunningLocked, tc.hakeeper)
		check(op.waitAnyShardReadyLocked, tc.shard)
	}
}

func TestWaitClusterConditionClosesHAKeeperClient(t *testing.T) {
	waitErr := errors.New("wait failed")
	closeErr := errors.New("close failed")
	tests := []struct {
		name     string
		waitErr  error
		closeErr error
	}{
		{
			name: "wait success",
		},
		{
			name:     "wait failure preserves primary error",
			waitErr:  waitErr,
			closeErr: closeErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &testHAKClient{closeErr: tt.closeErr}
			op := &operator{}
			op.reset.logger = zap.NewNop()

			err := op.waitClusterConditionWithClientFactory(
				func() (logservice.CNHAKeeperClient, error) {
					return client, nil
				},
				func(got logservice.CNHAKeeperClient) error {
					assert.Same(t, client, got)
					return tt.waitErr
				},
			)

			if tt.waitErr == nil {
				assert.NoError(t, err)
			} else {
				assert.Same(t, tt.waitErr, err)
			}
			assert.Equal(t, 1, client.closeCount)
		})
	}
}

func Test_waitAnyShardReadyLocked(t *testing.T) {
	conf := &cnservice.Config{}
	client := &testHAKClient{
		cfg: conf,
		mod: 2,
		cnt: 0,
	}

	op := &operator{}
	op.reset.logger = logutil.GetPanicLogger()

	err := op.waitAnyShardReadyLocked(client)
	assert.NoError(t, err)

	err = op.waitAnyShardReadyLocked(client)
	assert.Error(t, err)

	err = op.waitAnyShardReadyLocked(client)
	assert.NoError(t, err)
}

//func Test_waitHAKeeperReadyLocked(t *testing.T) {
//	op := &operator{}
//	op.reset.logger = logutil.GetPanicLogger()
//
//	_, err := op.waitHAKeeperReadyLocked()
//	assert.Error(t, err)
//}
