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
	"time"

	btoml "github.com/BurntSushi/toml"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/logservice"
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

func TestValidateHeartbeatDurations(t *testing.T) {
	for name, interval := range map[string]time.Duration{
		"negative interval":       -time.Nanosecond,
		"exceeds progress budget": logservice.ScheduleCommandPollInterval + time.Nanosecond,
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{UUID: "tn1"}
			cfg.HAKeeper.HeatbeatInterval.Duration = interval
			assert.ErrorContains(t, cfg.Validate(), "hakeeper heartbeat interval")
		})
	}
	cfg := Config{UUID: "tn1"}
	cfg.HAKeeper.HeatbeatTimeout.Duration = -time.Nanosecond
	assert.ErrorContains(t, cfg.Validate(), "hakeeper heartbeat timeout")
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

func TestCatalogGCIntervalConfig(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        time.Duration
		invalid     bool
	}{
		{name: "omitted"},
		{name: "explicit", input: "[GCCfg]\ncatalog-gc-interval = '1s'", want: time.Second},
		{name: "negative", input: "[GCCfg]\ncatalog-gc-interval = '-1s'", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{UUID: "tn1"}
			if _, err := btoml.Decode(tc.input, &cfg); !assert.NoError(t, err) {
				return
			}
			cfg.SetDefaultValue()
			err := cfg.Validate()
			if tc.invalid {
				assert.ErrorContains(t, err, "catalog GC interval")
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tc.want, cfg.GCCfg.CatalogGCInterval.Duration)
		})
	}
}

func TestLogServiceMaxWALRecordSizeConfig(t *testing.T) {
	cfg := Config{}
	_, err := btoml.Decode("[LogService]\nmax-wal-record-size = '64MiB'", &cfg)
	assert.NoError(t, err)
	assert.Equal(t, toml.ByteSize(64*1024*1024), cfg.LogService.MaxWALRecordSize)
}

func TestSecurityConfigFromTOML(t *testing.T) {
	var file struct {
		TN Config `toml:"tn"`
	}
	_, err := btoml.Decode(`
[tn.security]
trusted-networks = ["10.0.0.0/16", "192.168.5.7"]
ca-file = "ca.crt"
cert-file = "tn.crt"
key-file = "tn.key"
`, &file)
	assert.NoError(t, err)
	assert.Equal(t, morpc.SecurityConfig{
		TrustedNetworks: []string{"10.0.0.0/16", "192.168.5.7"},
		CAFile:          "ca.crt",
		CertFile:        "tn.crt",
		KeyFile:         "tn.key",
	}, file.TN.Security)

	// Files that cannot be loaded stop the service before it starts anything.
	file.TN.UUID = "tn"
	_, err = NewService(&file.TN, nil, nil, func(Service) {})
	assert.ErrorContains(t, err, "ca.crt")
}
