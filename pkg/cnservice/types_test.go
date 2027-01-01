// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cnservice

import (
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/matrixorigin/matrixone/pkg/bootstrap"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestCatalogSchemaCacheConfig(t *testing.T) {
	const serviceID = "catalog-schema-cache-config"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt) })
	for _, tc := range []struct {
		name, config string
		want         uint64
		bad          bool
	}{
		{"omitted", "", 640 << 20, false},
		{"empty section", "[cn.Engine.catalog-schema-cache]", 640 << 20, false},
		{"disabled", "[cn.Engine.catalog-schema-cache]\nmemory-budget = 0", 0, false},
		{"zero bytes", `[cn.Engine.catalog-schema-cache]
memory-budget = "0MB"`, 0, false},
		{"override", `[cn.Engine.catalog-schema-cache]
memory-budget = "512MB"`, 512 << 20, false},
		{"too small", `[cn.Engine.catalog-schema-cache]
memory-budget = "512KB"`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg struct{ CN Config }
			meta, err := toml.Decode(tc.config, &cfg)
			require.NoError(t, err)
			require.Empty(t, meta.Undecoded())
			cfg.CN.UUID = serviceID
			defaults := cfg.CN
			defaults.SetDefaultValue()
			err = cfg.CN.Validate()
			if tc.bad {
				require.ErrorContains(t, err, "memory-budget")
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, tc.want, cfg.CN.schemaCacheConfig().MemoryBudget)
			require.Equal(t, defaults.schemaCacheConfig(), cfg.CN.schemaCacheConfig())
		})
	}
}

func TestOpenTablesBudgetConfig(t *testing.T) {
	const serviceID = "open-tables-budget-config"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt) })
	for config, want := range map[string]int{
		"":                                    512 << 20,
		"[cn.Engine]\nopen-tables-budget = 0": 0,
		"[cn.Engine]\nopen-tables-budget = \"1GB\"": 1 << 30,
	} {
		var cfg struct{ CN Config }
		meta, err := toml.Decode(config, &cfg)
		require.NoError(t, err)
		require.Empty(t, meta.Undecoded())
		cfg.CN.UUID = serviceID
		require.NoError(t, cfg.CN.Validate())
		require.EqualValues(t, want, *cfg.CN.Engine.OpenTablesBudget)
	}
}

func TestUnsubscribeIdleTimeConfig(t *testing.T) {
	var cfg struct{ CN Config }
	meta, err := toml.Decode("[cn.Engine]\nunsubscribe-idle-time = \"10m\"", &cfg)
	require.NoError(t, err)
	require.Empty(t, meta.Undecoded())
	require.Equal(t, 10*time.Minute, cfg.CN.Engine.UnsubscribeIdleTime.Duration)
}

func TestCatalogUpgradeObjectLimitConfig(t *testing.T) {
	const serviceID = "catalog-upgrade-limit-config"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt) })
	for _, tc := range []struct {
		name  string
		value uint64
		want  uint64
		bad   bool
	}{
		{name: "default", want: bootstrap.DefaultCatalogUpgradeObjectBytes},
		{name: "minimum", value: bootstrap.CatalogUpgradePageBytes, want: bootstrap.CatalogUpgradePageBytes},
		{name: "larger object", value: 128 << 20, want: 128 << 20},
		{name: "below page budget", value: bootstrap.CatalogUpgradePageBytes - 1, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{UUID: serviceID, UpgradeCatalogObjectLimit: tc.value}
			err := cfg.Validate()
			if tc.bad {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadConfig), "%v", err)
				require.ErrorContains(t, err, "cn.upgrade-catalog-object-limit")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.UpgradeCatalogObjectLimit)
		})
	}
	var cfg Config
	_, err := toml.Decode("upgrade-catalog-object-limit = 134217728", &cfg)
	require.NoError(t, err)
	require.Equal(t, uint64(128<<20), cfg.UpgradeCatalogObjectLimit)
}

func TestISCPConfigurationCadences(t *testing.T) {
	const serviceID = "iscp-cadence-config"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt) })
	for _, tc := range []struct {
		name, input   string
		sync, persist time.Duration
		wantErr       string
	}{
		{name: "inherit", input: `uuid = "iscp-cadence-config"`},
		{name: "configured", input: `uuid = "iscp-cadence-config"
[iscp]
sync-task-interval = "11ms"
index-flush-watermark-interval = "23ms"`, sync: 11 * time.Millisecond, persist: 23 * time.Millisecond},
		{name: "negative discovery", input: `uuid = "iscp-cadence-config"
[iscp]
sync-task-interval = "-1ns"`, wantErr: "cn.iscp.sync-task-interval"},
		{name: "negative persistence", input: `uuid = "iscp-cadence-config"
[iscp]
index-flush-watermark-interval = "-1ns"`, wantErr: "cn.iscp.index-flush-watermark-interval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg Config
			_, err := toml.Decode(tc.input, &cfg)
			require.NoError(t, err)
			err = cfg.Validate()
			if tc.wantErr != "" {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadConfig), "%v", err)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.sync, cfg.ISCP.SyncTaskInterval.Duration)
			require.Equal(t, tc.persist, cfg.ISCP.IndexFlushWatermarkInterval.Duration)
		})
	}
}

func TestValidateRejectsRemovedMemoryEngines(t *testing.T) {
	for _, engineType := range []EngineType{"memory", "non-distributed-memory"} {
		t.Run(string(engineType), func(t *testing.T) {
			cfg := Config{UUID: "cn1"}
			cfg.Engine.Type = engineType
			require.ErrorContains(t, cfg.Validate(), "unsupported CN engine")
		})
	}
}

func TestValidateHeartbeatDurations(t *testing.T) {
	for name, interval := range map[string]time.Duration{
		"negative interval":       -time.Nanosecond,
		"exceeds progress budget": logservice.ScheduleCommandPollInterval + time.Nanosecond,
	} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{UUID: "cn1"}
			cfg.HAKeeper.HeatbeatInterval.Duration = interval
			require.ErrorContains(t, cfg.Validate(), "hakeeper heartbeat interval")
		})
	}
	cfg := Config{UUID: "cn1"}
	cfg.HAKeeper.HeatbeatTimeout.Duration = -time.Nanosecond
	require.ErrorContains(t, cfg.Validate(), "hakeeper heartbeat timeout")
}

func TestValidateServiceUUID(t *testing.T) {
	require.Panics(t, func() { _ = (&Config{}).Validate() })
	for _, id := range []string{".", "..", "../trace", "../shared2", "./cn", "cn/child", `cn\child`} {
		t.Run(id, func(t *testing.T) {
			err := (&Config{UUID: id}).Validate()
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadConfig), "%v", err)
		})
	}
	require.NoError(t, validateCNServiceUUID(strings.Repeat("é", 63)+"x"))
}

func TestTaskAndTransactionDefaults(t *testing.T) {
	const serviceID = "task-transaction-defaults"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt) })
	for _, mode := range []struct {
		name        string
		consistency int64
	}{
		{name: "optimistic", consistency: 1},
		{name: "pessimistic", consistency: -1},
	} {
		for _, defaultsOnly := range []bool{false, true} {
			cfg := Config{UUID: serviceID}
			cfg.Txn.Mode = mode.name
			cfg.TaskRunner.Parallelism = 7
			if defaultsOnly {
				cfg.SetDefaultValue()
			} else {
				require.NoError(t, cfg.Validate())
			}
			require.Equal(t, 7, cfg.TaskRunner.QueryLimit)
			require.Equal(t, 256, cfg.TaskRunner.MaxWaitTasks)
			require.Equal(t, 10*time.Second, cfg.TaskRunner.FetchTimeout.Duration)
			require.EqualValues(t, mode.consistency, cfg.Txn.EnableCNBasedConsistency)
			require.EqualValues(t, -1, cfg.Txn.EnableRefreshExpression)
			require.Equal(t, 2*time.Minute, cfg.Txn.MaxActiveAges.Duration)
		}
	}
	cfg := Config{UUID: serviceID}
	cfg.HAKeeper.HeatbeatInterval.Duration = -time.Second
	require.Error(t, cfg.Validate())
	require.Zero(t, cfg.TaskRunner.Parallelism)
	require.Zero(t, cfg.Txn.MaxActiveAges.Duration)
}

func TestServiceAddressAndHAKeeperDefaults(t *testing.T) {
	const serviceID = "address-defaults"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt) })
	for _, defaultsOnly := range []bool{false, true} {
		cfg := Config{UUID: serviceID, ServiceAddress: "cn.example:6002"}
		if defaultsOnly {
			cfg.SetDefaultValue()
		} else {
			require.NoError(t, cfg.Validate())
		}
		require.Equal(t, defaultListenAddress, cfg.ListenAddress)
		require.Equal(t, "cn.example:6002", cfg.ServiceAddress)
		require.Equal(t, "cn.example:19998", cfg.QueryServiceConfig.Address.ServiceAddress)
		require.Equal(t, time.Second, cfg.HAKeeper.HeatbeatInterval.Duration)
		require.Equal(t, 3*time.Second, cfg.HAKeeper.HeatbeatTimeout.Duration)
		require.Equal(t, 30*time.Second, cfg.HAKeeper.DiscoveryTimeout.Duration)
	}
	cfg := Config{UUID: serviceID}
	cfg.HAKeeper.HeatbeatInterval.Duration = -time.Second
	require.Error(t, cfg.Validate())
	require.Equal(t, defaultListenAddress, cfg.ListenAddress)
	require.Equal(t, 3*time.Second, cfg.HAKeeper.HeatbeatTimeout.Duration)
	require.Empty(t, cfg.QueryServiceConfig.Address.ServiceAddress)
}

func TestValidatePythonUdfClientContract(t *testing.T) {
	service := "python-udf-config-" + t.Name()
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
	moruntime.SetupServiceBasedRuntime(service, rt)

	disabled := Config{UUID: service}
	require.NoError(t, disabled.Validate())

	requiresOptIn := Config{UUID: service}
	requiresOptIn.PythonUdfClient.Enabled = true
	require.ErrorContains(t, requiresOptIn.Validate(), "allow-unisolated")

	requiresAddress := Config{UUID: service}
	requiresAddress.PythonUdfClient.Enabled = true
	requiresAddress.PythonUdfClient.AllowUnisolated = true
	require.ErrorContains(t, requiresAddress.Validate(), "missing python udf address")

	valid := Config{UUID: service}
	valid.PythonUdfClient.Enabled = true
	valid.PythonUdfClient.AllowUnisolated = true
	valid.PythonUdfClient.ServerAddress = "127.0.0.1:50051"
	require.NoError(t, valid.Validate())
}

func TestXCallRemoteEndpointsMapOntoThePythonClient(t *testing.T) {
	service := "xcall-remote-config-" + t.Name()
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
	moruntime.SetupServiceBasedRuntime(service, rt)
	parse := func(t *testing.T, input string) Config {
		var cfg Config
		metadata, err := toml.Decode(input, &cfg)
		require.NoError(t, err)
		require.Empty(t, metadata.Undecoded())
		cfg.UUID = service
		return cfg
	}
	const gates = `
[python-udf-client]
enabled = true
allow-unisolated = true
`

	cfg := parse(t, gates+`
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
`)
	require.NoError(t, cfg.Validate())
	require.Equal(t, "127.0.0.1:50051", cfg.PythonUdfClient.ServerAddress, "the endpoint is the Python address")

	cfg = parse(t, gates+`server-address = "127.0.0.1:50051"
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
`)
	require.NoError(t, cfg.Validate(), "both sections may set the address when they agree")

	for _, tc := range []struct {
		name, input, want string
	}{
		{"disagreeing addresses", gates + `server-address = "127.0.0.1:50052"
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
`, "disagree"},
		{"language no runtime serves", `
[[xcall-remote.endpoints]]
language = "java"
address = "127.0.0.1:50051"
`, `language "java": no remote runtime serves it`},
		{"two endpoints of a language", `
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
`, "two endpoints"},
		{"endpoint without an address", `
[[xcall-remote.endpoints]]
language = "python"
`, "needs a language and an address"},
		{"the gates stay explicit", `
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
[python-udf-client]
enabled = true
`, "allow-unisolated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := parse(t, tc.input)
			require.ErrorContains(t, cfg.Validate(), tc.want)
		})
	}

	disabled := parse(t, `
[[xcall-remote.endpoints]]
language = "python"
address = "127.0.0.1:50051"
`)
	require.NoError(t, disabled.Validate(), "an endpoint does not enable the Python runtime")
	require.False(t, disabled.PythonUdfClient.Enabled)
}

func TestComputeGroupConfig(t *testing.T) {
	const serviceID = "compute-group-config"
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() {
		rt.SetGlobalVariables(moruntime.ComputeGroup, clusterservice.ComputeGroup{})
		moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt)
	})
	load := func(config string) (Config, error) {
		var cfg struct{ CN Config }
		meta, err := toml.Decode("[cn]\n"+config, &cfg)
		require.NoError(t, err)
		require.Empty(t, meta.Undecoded())
		cfg.CN.UUID = serviceID
		return cfg.CN, cfg.CN.Validate()
	}

	_, err := load(`compute-group-account = "acc1"`)
	require.ErrorContains(t, err, "requires compute-group")
	_, err = load(`compute-group = "a b"`)
	require.ErrorContains(t, err, "compute-group")

	_, err = load("")
	require.NoError(t, err)
	require.True(t, clusterservice.LocalComputeGroup(serviceID).IsEmpty())

	cfg, err := load("compute-group = \"Analytics\"\ncompute-group-account = \"acc1\"")
	require.NoError(t, err)
	require.Equal(t, clusterservice.ComputeGroup{Account: "acc1", Name: "analytics"},
		clusterservice.LocalComputeGroup(serviceID))
	hb := (&service{cfg: &cfg, config: util.NewConfigData(nil)}).newCNStoreHeartbeat()
	require.Equal(t, "analytics", hb.ComputeGroup)
	require.Equal(t, "acc1", hb.ComputeGroupAccount)
}

func TestComputeGroupDaemonTasks(t *testing.T) {
	account := func(name string) map[string]metadata.LabelList {
		return map[string]metadata.LabelList{"account": {Labels: []string{name}}}
	}
	stores := map[string]logservicepb.CNStoreInfo{
		"plain":  {},
		"own":    {ComputeGroup: "g", ComputeGroupAccount: "acc1"},
		"shared": {ComputeGroup: "s", Labels: account("acc2")},
	}
	for _, tc := range []struct {
		cn, account string
		want        bool
	}{
		{"own", "acc1", true},
		{"own", "acc2", false},
		{"own", "sys", false},
		{"shared", "acc1", false},
		{"shared", "acc2", false},
		{"shared", "sys", false},
		{"plain", "acc1", false},
		{"plain", "acc2", true},
		{"plain", "sys", true},
	} {
		require.Equal(t, tc.want, cnCanClaimDaemonTask(stores, tc.cn, tc.account), "%+v", tc)
	}
}
