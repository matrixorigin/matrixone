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

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/morpc/testcert"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type closeTrackingFileService struct {
	fileservice.FileService
	closeCount int
}

func (f *closeTrackingFileService) Close(ctx context.Context) {
	f.closeCount++
	f.FileService.Close(ctx)
}

func TestParseTNConfig(t *testing.T) {
	data := `
	# service node type, [TN|CN|LOG]
	service-type = "TN"
	
	[log]
	level = "debug"
	format = "json"
	max-size = 512

	[hakeeper-client]
	service-addresses = [
		"1",
		"2"
	]
	
	[[fileservice]]
	# local fileservice instance, used to store TAE Data and TNStore metadata.
	name = "local"
	# use disk as fileservice backend
	backend = "DISK"
	# set the directory used by DISK backend. There must has a file named "thisisalocalfileservicedir"
	# in the data dir
	data-dir = "data dir"
	
	[[fileservice]]
	# s3 fileservice instance, used to store data.
	name = "SHARED"
	# use disk as fileservice backend.
	backend = "DISK"
	# set the directory used by DISK backend. There must has a file named "thisisalocalfileservicedir"
	# in the data dir
	data-dir = "data dir"
	
	[tn.Txn.Storage]
	# txn storage backend implementation. [TAE|MEMKV]
	backend = "MEMKV"
	`
	cfg := &Config{}
	err := parseFromString(data, cfg)
	assert.NoError(t, err)
	assert.Equal(t, tnservice.StorageMEMKV, cfg.getTNServiceConfig().Txn.Storage.Backend)
	assert.Equal(t, 2, len(cfg.FileServices))
	assert.Equal(t, "local", cfg.FileServices[0].Name)
	assert.Equal(t, defines.SharedFileServiceName, cfg.FileServices[1].Name)
	assert.Equal(t, 2, len(cfg.getTNServiceConfig().HAKeeper.ClientConfig.ServiceAddresses))
}

func TestFileServiceFactory(t *testing.T) {
	ctx := context.Background()

	c := &Config{}
	c.FileServices = append(c.FileServices, fileservice.Config{
		Name:    "a",
		Backend: "MEM",
	})
	c.FileServices = append(c.FileServices, fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "MEM",
	})
	c.FileServices = append(c.FileServices, fileservice.Config{
		Name:    defines.SharedFileServiceName,
		Backend: "MEM",
	})
	c.FileServices = append(c.FileServices, fileservice.Config{
		Name:    defines.ETLFileServiceName,
		Backend: "DISK-ETL",
	})
	c.FileServices = append(c.FileServices, fileservice.Config{
		Name:    defines.TmpFileServiceName,
		Backend: "DISK-TMP",
	})

	fs, err := c.createFileService(ctx, metadata.ServiceType_CN, "")
	assert.NoError(t, err)
	assert.NotNil(t, fs)
}

func TestCreateFileServiceWithCreatorClosesUnpublishedServices(t *testing.T) {
	cfg := &Config{
		FileServices: []fileservice.Config{
			{Name: defines.LocalFileServiceName, Backend: "MEM"},
			{Name: defines.SharedFileServiceName, Backend: "MEM"},
		},
	}
	cfg.Observability.DisableMetric = true
	cfg.Observability.DisableTrace = true
	local, err := fileservice.NewMemoryFS(defines.LocalFileServiceName, fileservice.CacheConfig{}, nil)
	require.NoError(t, err)
	tracked := &closeTrackingFileService{FileService: local}
	permanent := errors.New("permanent")
	nodeUUID := "proxy-partial-cleanup"

	_, err = cfg.createFileServiceWithCreator(
		context.Background(),
		metadata.ServiceType_PROXY,
		nodeUUID,
		func(_ context.Context, fsCfg fileservice.Config, _ []*perfcounter.CounterSet) (fileservice.FileService, error) {
			if fsCfg.Name == defines.LocalFileServiceName {
				return tracked, nil
			}
			return nil, permanent
		},
	)
	require.ErrorIs(t, err, permanent)
	require.Equal(t, 1, tracked.closeCount)
	_, published := perfcounter.Named.Load(perfcounter.NameForFileService(
		metadata.ServiceType_PROXY.String(), nodeUUID, defines.LocalFileServiceName,
	))
	require.False(t, published)
}

func TestCreateFileServiceWithCreatorClosesPartialServicesOnRetryCancellation(t *testing.T) {
	cfg := &Config{
		FileServices: []fileservice.Config{
			{Name: defines.LocalFileServiceName, Backend: "MEM"},
			{Name: defines.SharedFileServiceName, Backend: "MEM"},
		},
	}
	cfg.Observability.DisableMetric = true
	cfg.Observability.DisableTrace = true
	local, err := fileservice.NewMemoryFS(defines.LocalFileServiceName, fileservice.CacheConfig{}, nil)
	require.NoError(t, err)
	tracked := &closeTrackingFileService{FileService: local}
	ctx, cancel := context.WithCancel(context.Background())
	sharedAttempts := 0

	_, err = cfg.createFileServiceWithCreator(
		ctx,
		metadata.ServiceType_PROXY,
		"proxy-cancel-cleanup",
		func(
			ctx context.Context,
			fsCfg fileservice.Config,
			counterSets []*perfcounter.CounterSet,
		) (fileservice.FileService, error) {
			return createProxyFileServiceWithRetry(
				ctx,
				fsCfg,
				counterSets,
				func(
					context.Context,
					fileservice.Config,
					[]*perfcounter.CounterSet,
				) (fileservice.FileService, error) {
					if fsCfg.Name == defines.LocalFileServiceName {
						return tracked, nil
					}
					sharedAttempts++
					return nil, &net.DNSError{Err: "no such host", Name: "minio"}
				},
				func(ctx context.Context, _ time.Duration) error {
					cancel()
					return ctx.Err()
				},
			)
		},
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, sharedAttempts)
	require.Equal(t, 1, tracked.closeCount)
	_, published := perfcounter.Named.Load(perfcounter.NameForFileService(
		metadata.ServiceType_PROXY.String(), "proxy-cancel-cleanup", defines.LocalFileServiceName,
	))
	require.False(t, published)
}

func TestCreateFileServiceWithCreatorRetainsSuccessfulServicesAcrossRetry(t *testing.T) {
	configs := []fileservice.Config{
		{Name: defines.LocalFileServiceName, Backend: "MEM"},
		{Name: defines.SharedFileServiceName, Backend: "MEM"},
		{Name: defines.ETLFileServiceName, Backend: "MEM"},
		{Name: defines.TmpFileServiceName, Backend: "MEM"},
	}
	cfg := &Config{FileServices: configs}
	cfg.Observability.DisableMetric = true
	cfg.Observability.DisableTrace = true
	nodeUUID := "proxy-retain-success"
	t.Cleanup(func() {
		for _, fsCfg := range configs {
			perfcounter.Named.Delete(perfcounter.NameForFileService(
				metadata.ServiceType_PROXY.String(), nodeUUID, fsCfg.Name,
			))
		}
		perfcounter.Named.Delete(perfcounter.NameForNode(metadata.ServiceType_PROXY.String(), nodeUUID))
	})

	attempts := make(map[string]int)
	rawCreator := func(
		ctx context.Context,
		fsCfg fileservice.Config,
		counterSets []*perfcounter.CounterSet,
	) (fileservice.FileService, error) {
		attempts[fsCfg.Name]++
		if fsCfg.Name == defines.SharedFileServiceName && attempts[fsCfg.Name] < 3 {
			return nil, &net.DNSError{Err: "no such host", Name: "minio"}
		}
		return fileservice.NewFileService(ctx, fsCfg, counterSets)
	}
	retryingCreator := func(
		ctx context.Context,
		fsCfg fileservice.Config,
		counterSets []*perfcounter.CounterSet,
	) (fileservice.FileService, error) {
		return createProxyFileServiceWithRetry(
			ctx,
			fsCfg,
			counterSets,
			rawCreator,
			func(context.Context, time.Duration) error { return nil },
		)
	}

	fs, err := cfg.createFileServiceWithCreator(
		context.Background(),
		metadata.ServiceType_PROXY,
		nodeUUID,
		retryingCreator,
	)
	require.NoError(t, err)
	defer fs.Close(context.Background())
	require.Equal(t, 1, attempts[defines.LocalFileServiceName])
	require.Equal(t, 3, attempts[defines.SharedFileServiceName])
	require.Equal(t, 1, attempts[defines.ETLFileServiceName])
	require.Equal(t, 1, attempts[defines.TmpFileServiceName])
}

func TestResolveGossipSeedAddresses(t *testing.T) {
	tests := []struct {
		addrs   []string
		results []string
		err     error
	}{
		{
			[]string{"localhost:32001", "localhost:32011"},
			[]string{"127.0.0.1:32001", "127.0.0.1:32011"},
			nil,
		},
		{
			[]string{"localhost:32001", "localhost:32011", "127.0.0.1:32021"},
			[]string{"127.0.0.1:32001", "127.0.0.1:32011", "127.0.0.1:32021"},
			nil,
		},
		{
			[]string{"127.0.0.1:32001"},
			[]string{"127.0.0.1:32001"},
			nil,
		},
		{
			// The empty DNS label forces lookup failure even with wildcard DNS.
			[]string{"localhost:32001", "of-course-no-such-address42033..invalid:32001"},
			[]string{"127.0.0.1:32001", "of-course-no-such-address42033..invalid:32001"},
			nil,
		},
	}

	for _, tt := range tests {
		cfg := Config{
			LogService: logservice.Config{
				GossipSeedAddresses: tt.addrs,
			},
		}
		err := cfg.LogService.ResolveGossipSeedAddresses()
		if err != tt.err {
			t.Errorf("expected %v, got %v", tt.err, err)
		}
		if got := cfg.LogService.GossipSeedAddresses; !reflect.DeepEqual(got, tt.results) {
			t.Errorf("expected %v, got %v", tt.results, got)
		}
	}
}

func TestGossipSeedAddressesAreResolved(t *testing.T) {
	data := `
	service-type = "LOG"

[log]
level = "debug"
format = "json"
max-size = 512

[logservice]
deployment-id = 1
uuid = "9c4dccb4-4d3c-41f8-b482-5251dc7a41bf"
gossip-seed-addresses = [
  "localhost:32002",
]

[logservice.BootstrapConfig]
bootstrap-cluster = true
num-of-log-shards = 1
num-of-tn-shards = 1
num-of-log-shard-replicas = 1
init-hakeeper-members = [
  "131072:9c4dccb4-4d3c-41f8-b482-5251dc7a41bf",
]

[hakeeper-client]
service-addresses = [
  "127.0.0.1:32000",
]
	`
	cfg := &Config{}
	err := parseFromString(data, cfg)
	assert.NoError(t, err)
	assert.NoError(t, cfg.validate())
	assert.NoError(t, cfg.LogService.ResolveGossipSeedAddresses())
	assert.Equal(t, 1, len(cfg.LogService.GossipSeedAddresses))
	assert.Equal(t, "127.0.0.1:32002", cfg.LogService.GossipSeedAddresses[0])
}

func TestDumpCommonConfig(t *testing.T) {
	cfg1 := *NewConfig()
	_, err := dumpCommonConfig(cfg1)
	assert.NoError(t, err)
}

func TestMongoDBEnablementConfigDefaults(t *testing.T) {
	for _, tc := range []struct {
		name        string
		input       string
		wantEnabled bool
	}{
		{name: "omitted", input: "", wantEnabled: true},
		{name: "explicit disable", input: "[cn.frontend.mongodb]\nenable = false\n", wantEnabled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewConfig()
			require.NoError(t, parseFromString(tc.input, cfg))
			require.NoError(t, cfg.setDefaultValue())
			require.Equal(t, tc.wantEnabled, cfg.CN.Frontend.MongoDB.Enable)
			require.False(t, cfg.CN.Frontend.MongoDB.EnablePerAccount)
			require.False(t, cfg.CN.Frontend.MongoDB.AllowLoopback)
			require.Empty(t, cfg.CN.Frontend.MongoDB.AllowedHostSuffixes)
			require.Empty(t, cfg.CN.Frontend.MongoDB.AllowedCIDRs)

			// Service construction and config reporting may default the same
			// object again; an explicit false must remain stable.
			cfg.CN.SetDefaultValue()
			require.Equal(t, tc.wantEnabled, cfg.CN.Frontend.MongoDB.Enable)
		})
	}
}

func TestArrowLoadConfigDefaults(t *testing.T) {
	for _, test := range []struct {
		name               string
		input              string
		enabled            bool
		s3Enabled          bool
		distributedEnabled bool
	}{
		{name: "omitted", enabled: true, s3Enabled: true, distributedEnabled: true},
		{
			name: "explicit disable", input: `[cn.frontend.arrow-load]
enabled = false
s3-enabled = false
distributed-enabled = false
`,
		},
		{
			name: "distributed rollback", input: `[cn.frontend.arrow-load]
enabled = true
s3-enabled = true
distributed-enabled = false
`,
			enabled: true, s3Enabled: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := NewConfig()
			require.NoError(t, parseFromString(test.input, cfg))
			require.NoError(t, cfg.setDefaultValue())
			require.Equal(t, test.enabled, cfg.CN.Frontend.ArrowLoad.Enabled)
			require.Equal(t, test.s3Enabled, cfg.CN.Frontend.ArrowLoad.S3Enabled)
			require.Equal(t, test.distributedEnabled, cfg.CN.Frontend.ArrowLoad.DistributedEnabled)

			// CN construction validates the frontend configuration again. Keep
			// every explicit rollback value stable across that second pass.
			cfg.CN.SetDefaultValue()
			require.Equal(t, test.enabled, cfg.CN.Frontend.ArrowLoad.Enabled)
			require.Equal(t, test.s3Enabled, cfg.CN.Frontend.ArrowLoad.S3Enabled)
			require.Equal(t, test.distributedEnabled, cfg.CN.Frontend.ArrowLoad.DistributedEnabled)
		})
	}
}

func TestClockOffsetBoundRetainedWhenMonitoringDisabled(t *testing.T) {
	validators := []struct {
		name string
		call func(*Config) error
	}{
		{name: "validate loaded config", call: (*Config).validate},
		{name: "apply programmatic defaults", call: (*Config).setDefaultValue},
	}
	for _, validator := range validators {
		t.Run(validator.name, func(t *testing.T) {
			cfg := NewConfig()
			cfg.ServiceType = metadata.ServiceType_CN.String()
			require.False(t, cfg.Clock.EnableCheckMaxClockOffset)
			require.NoError(t, validator.call(cfg))
			require.Equal(t, defaultMaxClockOffset, cfg.Clock.MaxClockOffset.Duration)

			cfg = NewConfig()
			cfg.ServiceType = metadata.ServiceType_CN.String()
			cfg.Clock.MaxClockOffset.Duration = -time.Nanosecond
			require.ErrorContains(t, validator.call(cfg), "max-clock-offset must be positive")

			cfg = NewConfig()
			cfg.ServiceType = metadata.ServiceType_CN.String()
			cfg.Clock.MaxClockOffset.Duration = time.Second
			cfg.CN.Frontend.ConnectTimeout.Duration = 2*time.Second + time.Nanosecond
			require.ErrorContains(t, validator.call(cfg), "authentication freshness clock budget 2.000000001s")

			// Authentication uses the connection deadline directly. A short
			// ordinary transaction-creation timeout must not make an otherwise
			// valid CN fail startup.
			cfg.CN.Frontend.ConnectTimeout.Duration = 2*time.Second + 2*time.Nanosecond
			cfg.CN.Frontend.CreateTxnOpTimeout.Duration = time.Nanosecond
			require.NoError(t, validator.call(cfg))

			// Catalog authentication is unreachable when user checks are skipped,
			// so its connection-timeout budget must not reject startup.
			cfg = NewConfig()
			cfg.ServiceType = metadata.ServiceType_CN.String()
			cfg.Clock.MaxClockOffset.Duration = time.Second
			cfg.CN.Frontend.ConnectTimeout.Duration = time.Nanosecond
			cfg.CN.Frontend.SkipCheckUser = true
			require.NoError(t, validator.call(cfg))

			// Skipping authentication does not bypass the general clock contract.
			cfg.Clock.MaxClockOffset.Duration = -time.Nanosecond
			require.ErrorContains(t, validator.call(cfg), "max-clock-offset must be positive")
		})
	}
}

func TestNewLocalClockRetainsOffsetWhenMonitoringDisabled(t *testing.T) {
	cfg := NewConfig()
	cfg.Clock.MaxClockOffset.Duration = defaultMaxClockOffset
	require.False(t, cfg.Clock.EnableCheckMaxClockOffset)

	s := stopper.NewStopper("clock-offset-contract")
	t.Cleanup(func() { s.Stop() })
	require.Equal(t, defaultMaxClockOffset, newLocalClock(cfg, s).MaxOffset())
}

func TestObservabilityRetiresSpansByDefault(t *testing.T) {
	cfg := NewConfig()
	effective := cfg.getObservabilityConfig()
	require.True(t, effective.DisableSpan)
	require.False(t, effective.DisableTrace)
	require.False(t, effective.DisableError)

	// Keep accepting the legacy key. Runtime Span recording remains retired even
	// when old configuration explicitly sets it to false.
	cfg = NewConfig()
	err := parseFromString("[observability]\ndisable-span = false", cfg)
	require.NoError(t, err)
	effective = cfg.getObservabilityConfig()
	require.False(t, effective.DisableSpan)
	require.False(t, effective.DisableTrace)
	require.False(t, effective.DisableError)

	// The current key must win over the deprecated v1.2 key when both exist.
	cfg = NewConfig()
	err = parseFromString("[observability]\ndisable-span = false\ndisableSpan = true", cfg)
	require.NoError(t, err)
	effective = cfg.getObservabilityConfig()
	require.False(t, effective.DisableSpan)
}

func TestSiriusConfigurationUsesOnlyCurrentSchema(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		invalid     bool
	}{
		{"minimal", "[cn.sirius]\nenabled=true\nnative-config-path='sirius.yaml'", false},
		{"disabled", "[cn.sirius]\nenabled=false", false},
		{"backend", "[cn.sirius]\nbackend='embedded'", true},
		{"input mode", "[cn.sirius]\ninput-mode='mo'", true},
		{"empty address", "[cn.sirius]\nflight-address=''", true},
		{"zero limit", "[cn.sirius]\nmax-batch-bytes=0", true},
		{"false benchmark", "[cn.sirius]\nbenchmark-no-gc=false", true},
		{"unknown", "[cn.sirius]\nunused=1", true},
		{"inline", "[cn]\nsirius={enabled=false, backend='flight'}", true},
		{"empty table", "[cn.sirius.backend]", true},
		{"case folded", "[CN.SIRIUS]\nbackend='flight'", true},
		{"unrelated", "[unrelated]\nunknown=1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg Config
			err := parseFromString(tc.input, &cfg)
			if tc.invalid {
				require.ErrorContains(t, err, "unknown Sirius configuration key")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCreateFileServiceEnablesIndexFileCacheOnlyForCNShared(t *testing.T) {
	for _, serviceType := range []metadata.ServiceType{
		metadata.ServiceType_CN, metadata.ServiceType_TN, metadata.ServiceType_LOG, metadata.ServiceType_PROXY,
	} {
		configs := []fileservice.Config{
			{Name: defines.LocalFileServiceName, Backend: "MEM"},
			{Name: defines.SharedFileServiceName, Backend: "MEM"},
			{Name: defines.ETLFileServiceName, Backend: "MEM"},
			{Name: defines.TmpFileServiceName, Backend: "MEM"},
		}
		cfg := &Config{FileServices: configs}
		cfg.Observability.DisableMetric = true
		cfg.Observability.DisableTrace = true
		nodeUUID := "index-file-cache-" + serviceType.String()
		enabled := make(map[string]bool)
		fs, err := cfg.createFileServiceWithCreator(
			context.Background(),
			serviceType,
			nodeUUID,
			func(ctx context.Context, fsCfg fileservice.Config, counterSets []*perfcounter.CounterSet) (fileservice.FileService, error) {
				enabled[fsCfg.Name] = fsCfg.Cache.IndexFileCacheEnabled
				return fileservice.NewFileService(ctx, fsCfg, counterSets)
			},
		)
		require.NoError(t, err)
		fs.Close(context.Background())
		for _, fsCfg := range configs {
			perfcounter.Named.Delete(perfcounter.NameForFileService(serviceType.String(), nodeUUID, fsCfg.Name))
		}
		perfcounter.Named.Delete(perfcounter.NameForNode(serviceType.String(), nodeUUID))

		for name, on := range enabled {
			want := serviceType == metadata.ServiceType_CN && name == defines.SharedFileServiceName
			require.Equal(t, want, on, "%s %s", serviceType, name)
		}
		require.Len(t, enabled, len(configs))
	}
}

func TestCNSharedFileServiceHasIndexFileCache(t *testing.T) {
	for setting, configured := range map[string]bool{
		"": true, `index-file-disk-capacity = "2GB"`: true, `index-file-disk-capacity = "0"`: false,
	} {
		testCNSharedFileServiceIndexFileCache(t, setting, configured)
	}
}

func testCNSharedFileServiceIndexFileCache(t *testing.T, setting string, configured bool) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "cn.toml")
	require.NoError(t, os.WriteFile(cfgFile, []byte(fmt.Sprintf(`
service-type = "CN"
data-dir = %[1]q

[[fileservice]]
name = "LOCAL"
backend = "DISK-V2"
data-dir = %[2]q

[[fileservice]]
name = "SHARED"
backend = "DISK-V2"
data-dir = %[3]q

[fileservice.cache]
disk-capacity = "1GB"
%[4]s
`, dir, filepath.Join(dir, "local2"), filepath.Join(dir, "shared2"), setting)), 0644))

	for _, tc := range []struct {
		serviceType metadata.ServiceType
		want        bool
	}{{metadata.ServiceType_CN, configured}, {metadata.ServiceType_TN, false}} {
		cfg := NewConfig()
		require.NoError(t, parseConfigFromFile(cfgFile, cfg))
		require.NoError(t, cfg.setDefaultValue())
		cfg.Observability.DisableMetric = true
		cfg.Observability.DisableTrace = true
		nodeUUID := "index-file-cache-e2e-" + tc.serviceType.String()
		fs, err := cfg.createFileService(context.Background(), tc.serviceType, nodeUUID)
		require.NoError(t, err)

		c := fileservice.GetIndexFileCache(fs)
		require.Equal(t, tc.want, c != nil, tc.serviceType)
		if c != nil {
			written, err := c.Put(context.Background(), "1/ab/0/sum", []fileservice.IndexCacheFile{{
				Name: "data",
				Open: func(context.Context) (io.ReadCloser, error) {
					return io.NopCloser(strings.NewReader("payload")), nil
				},
			}})
			require.NoError(t, err)
			require.True(t, written)
			entries, err := os.ReadDir(filepath.Join(dir, "shared2-cache-index-file"))
			require.NoError(t, err)
			require.NotEmpty(t, entries, "the index-file cache lives next to the SHARED disk cache path")
		}
		fs.Close(context.Background())
		for _, fsCfg := range cfg.FileServices {
			perfcounter.Named.Delete(perfcounter.NameForFileService(tc.serviceType.String(), nodeUUID, fsCfg.Name))
		}
		perfcounter.Named.Delete(perfcounter.NameForNode(tc.serviceType.String(), nodeUUID))
	}
}

// The certificate files can change between the setup of the HAKeeper clients and
// the construction of the service. Both must use the same files.
func TestSecurityFilesLoadedOncePerStart(t *testing.T) {
	ca := testcert.NewCA(t)
	newSecurity := func(name string) morpc.SecurityConfig {
		cert, key := ca.Issue(t, name)
		return morpc.SecurityConfig{CAFile: ca.File, CertFile: cert, KeyFile: key}
	}
	isTN := func(string) bool { return false }
	var cfg Config
	cfg.CN.Security = newSecurity("cn.matrixone.internal")
	cfg.LogService.Security = newSecurity("log.matrixone.internal")
	cfg.ProxyConfig.Security = newSecurity("proxy.matrixone.internal")
	cfg.TNCompatible = &tnservice.Config{Security: newSecurity("tn.matrixone.internal")}
	for _, test := range []struct {
		st     metadata.ServiceType
		files  morpc.SecurityConfig
		create func() (*morpc.Security, error)
	}{
		{metadata.ServiceType_CN, cfg.CN.Security, func() (*morpc.Security, error) {
			return morpc.NewCNSecurity(cfg.getCNServiceConfig().Security, isTN)
		}},
		{metadata.ServiceType_TN, cfg.TNCompatible.Security, func() (*morpc.Security, error) {
			return morpc.NewTNSecurity(cfg.getTNServiceConfig().Security)
		}},
		{metadata.ServiceType_LOG, cfg.LogService.Security, func() (*morpc.Security, error) {
			return morpc.NewLogSecurity(cfg.getLogServiceConfig().Security)
		}},
		{metadata.ServiceType_PROXY, cfg.ProxyConfig.Security, func() (*morpc.Security, error) {
			return morpc.NewProxySecurity(cfg.getProxyConfig().Security)
		}},
	} {
		t.Run(test.st.String(), func(t *testing.T) {
			require.NoError(t, cfg.initHAKeeperSecurity(test.st))
			require.Len(t, cfg.HAKeeperClient.BackendOptions, 1)
			require.NoError(t, os.WriteFile(test.files.KeyFile, []byte("not a key"), 0600))
			security, err := test.create()
			require.NoError(t, err)
			require.NotNil(t, security)
			// The next start reads the files again.
			require.Error(t, cfg.initHAKeeperSecurity(test.st))
			require.Empty(t, cfg.HAKeeperClient.BackendOptions)
		})
	}
}
