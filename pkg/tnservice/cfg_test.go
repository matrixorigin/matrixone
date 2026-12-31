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

package tnservice

import (
	"testing"

	btoml "github.com/BurntSushi/toml"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/stretchr/testify/assert"
)

func TestValidateRejectsInvalidLogtailRPCMessageSize(t *testing.T) {
	for _, size := range []toml.ByteSize{1, 101 * 1024 * 1024} {
		c := &Config{UUID: "tn1"}
		c.LogtailServer.RpcMaxMessageSize = size
		assert.Error(t, c.Validate())
	}
}

func TestValidateRejectsRemovedMemoryStorage(t *testing.T) {
	c := &Config{UUID: "tn1"}
	c.Txn.Storage.Backend = "MEM"
	assert.ErrorContains(t, c.Validate(), "txn storage backend not support")
}

func TestValidate(t *testing.T) {
	c := &Config{}
	assert.Error(t, c.Validate())
	c.UUID = "dn1"
	assert.NoError(t, c.Validate())
	assert.Equal(t, c.ListenAddress, defaultListenAddress)
	assert.Equal(t, c.ServiceAddress, defaultServiceAddress)
	assert.Equal(t, StorageTAE, c.Txn.Storage.Backend)
	assert.Equal(t, defaultZombieTimeout, c.Txn.ZombieTimeout.Duration)
	assert.Equal(t, defaultDiscoveryTimeout, c.HAKeeper.DiscoveryTimeout.Duration)
	assert.Equal(t, defaultHeatbeatInterval, c.HAKeeper.HeatbeatInterval.Duration)
	assert.Equal(t, defaultHeatbeatTimeout, c.HAKeeper.HeatbeatTimeout.Duration)
	assert.Equal(t, defaultConnectTimeout, c.LogService.ConnectTimeout.Duration)
	assert.Equal(t, options.DefaultCheckpointIncrementalInterval, c.Ckp.IncrementalInterval.Duration)
	assert.Equal(t, "true", c.Txn.IncrementalDedup)
}

func TestDefaulValue(t *testing.T) {
	c := Config{}
	c.SetDefaultValue()
	assert.Equal(t, options.DefaultCheckpointIncrementalInterval, c.Ckp.IncrementalInterval.Duration)
}

func TestLogServiceMaxWALRecordSizeConfig(t *testing.T) {
	cfg := Config{}
	_, err := btoml.Decode("[LogService]\nmax-wal-record-size = '64MiB'\nreceiver-max-message-size = '32MiB'", &cfg)
	assert.NoError(t, err)
	assert.Equal(t, toml.ByteSize(64*1024*1024), cfg.LogService.MaxWALRecordSize)
	assert.Equal(t, toml.ByteSize(32*1024*1024), cfg.LogService.ReceiverMaxMessageSize)
}

func TestGCAccountPagingRequiresOptIn(t *testing.T) {
	cfg := Config{UUID: "tn1"}
	requireValid := func(want bool) {
		t.Helper()
		if assert.NoError(t, cfg.Validate()) {
			assert.Equal(t, want, cfg.GCCfg.GCAccountPaging)
		}
	}
	requireValid(false)
	_, err := btoml.Decode("[GCCfg]\ngc-account-paging = true", &cfg)
	if assert.NoError(t, err) {
		requireValid(true)
	}
}
