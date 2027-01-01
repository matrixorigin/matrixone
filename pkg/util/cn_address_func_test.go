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

package util

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	log "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

type testHAKeeperClient struct {
	sync.RWMutex
	value log.ClusterDetails
}

func (c *testHAKeeperClient) addCN(state metadata.WorkState, serviceIDs ...string) {
	c.Lock()
	defer c.Unlock()
	for _, id := range serviceIDs {
		c.value.CNStores = append(c.value.CNStores, log.CNStore{
			UUID:       id,
			SQLAddress: id,
			WorkState:  state,
		})
	}
}

func (c *testHAKeeperClient) GetClusterDetails(ctx context.Context) (log.ClusterDetails, error) {
	c.Lock()
	defer c.Unlock()
	return c.value, nil
}

func (c *testHAKeeperClient) GetClusterState(ctx context.Context) (log.CheckerState, error) {
	return log.CheckerState{}, nil
}

func TestAddressFunc(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.NewRuntime(metadata.ServiceType_CN, "test", logutil.GetGlobalLogger()))
	t.Run("no client", func(t *testing.T) {
		getClient := func() HAKeeperClient {
			return nil
		}
		fn := AddressFunc("", getClient)
		ctx := context.Background()
		cn, err := fn(ctx, true)
		assert.Error(t, err)
		assert.Equal(t, "", cn)
	})

	t.Run("no cn", func(t *testing.T) {
		getClient := func() HAKeeperClient {
			return &testHAKeeperClient{}
		}
		fn := AddressFunc("", getClient)
		ctx := context.Background()
		cn, err := fn(ctx, true)
		assert.Error(t, err)
		assert.Equal(t, "", cn)
	})

	t.Run("one available cn", func(t *testing.T) {
		client := &testHAKeeperClient{}
		client.addCN(metadata.WorkState_Working, "cn1")
		client.addCN(metadata.WorkState_Draining, "cn2")
		getClient := func() HAKeeperClient {
			return client
		}
		fn := AddressFunc("", getClient)
		ctx := context.Background()
		cn, err := fn(ctx, false) // set false to return the last one.
		assert.NoError(t, err)
		assert.Equal(t, "cn1", cn)
	})

	t.Run("multi cn", func(t *testing.T) {
		client := &testHAKeeperClient{}
		client.addCN(metadata.WorkState_Working, "cn1")
		client.addCN(metadata.WorkState_Working, "cn2")
		client.addCN(metadata.WorkState_Working, "cn3")
		client.addCN(metadata.WorkState_Working, "cn4")
		getClient := func() HAKeeperClient {
			return client
		}
		fn := AddressFunc("", getClient)
		ctx := context.Background()
		_, err := fn(ctx, true)
		assert.NoError(t, err)
	})

	for _, phase := range []string{"preparing", "enabled", "disabled"} {
		t.Run(phase, func(t *testing.T) {
			sid := t.Name()
			runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
			runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.BackgroundCNSelector,
				clusterservice.NewSelector().SelectByLabel(map[string]string{"role": "background"}, clusterservice.EQ))
			client := &testHAKeeperClient{value: log.ClusterDetails{
				ViewMetadataAdmission: &log.ViewMetadataAdmission{
					Preparing: phase == "preparing", Enabled: phase == "enabled",
				},
				CNStores: []log.CNStore{
					{UUID: "ready", SQLAddress: "ready", WorkState: metadata.WorkState_Working, ViewMetadataAdmissionReady: true},
					{UUID: "pending", SQLAddress: "pending", WorkState: metadata.WorkState_Working,
						Labels: map[string]metadata.LabelList{"role": {Labels: []string{"background"}}}},
				},
			}}
			fn := AddressFunc(sid, func() HAKeeperClient { return client })
			for _, random := range []bool{false, true} {
				address, err := fn(context.Background(), random)
				require.NoError(t, err)
				want := "ready"
				if phase == "disabled" {
					want = "pending"
				}
				require.Equal(t, want, address, "labels must not override SQL admission")
			}
			client.value.CNStores = client.value.CNStores[1:]
			_, err := fn(context.Background(), false)
			if phase == "disabled" {
				require.NoError(t, err)
			} else {
				require.Error(t, err, "no admitted CN must return an error, not a pending SQL endpoint")
			}
		})
	}
}

func TestAddressFuncComputeGroup(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.NewRuntime(metadata.ServiceType_CN, "test", logutil.GetGlobalLogger()))
	client := &testHAKeeperClient{}
	client.addCN(metadata.WorkState_Working, "plain", "grouped")
	client.value.CNStores[1].ComputeGroup = "g"
	client.value.CNStores[1].Labels = map[string]metadata.LabelList{}
	fn := AddressFunc("", func() HAKeeperClient { return client })
	addr, err := fn(context.Background(), false)
	assert.NoError(t, err)
	assert.Equal(t, "plain", addr)
	client.value.CNStores = client.value.CNStores[1:]
	addr, err = fn(context.Background(), false)
	assert.NoError(t, err)
	assert.Equal(t, "grouped", addr)
}
