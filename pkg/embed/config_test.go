// Copyright 2021-2024 Matrix Origin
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
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTNConfig(t *testing.T) {
	data := `
	# service node type, [TN|CN|LOG]
	service-type = "TN"

	[log]
	level = "debug"
	format = "json"
	max-size = 512

	[hakeeper-client]
	backend-read-timeout = "20s"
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
	cfg := &ServiceConfig{}
	err := parseFromString(data, cfg)
	assert.NoError(t, err)
	assert.Equal(t, tnservice.StorageMEMKV, cfg.getTNServiceConfig().Txn.Storage.Backend)
	assert.Equal(t, 2, len(cfg.FileServices))
	assert.Equal(t, 20*time.Second, cfg.HAKeeperClient.BackendReadTimeout.Duration)
	assert.Equal(t, "local", cfg.FileServices[0].Name)
	assert.Equal(t, defines.SharedFileServiceName, cfg.FileServices[1].Name)
	assert.Equal(t, 2, len(cfg.getTNServiceConfig().HAKeeper.ClientConfig.ServiceAddresses))
}

func TestFileServiceFactory(t *testing.T) {
	ctx := context.Background()

	c := &ServiceConfig{}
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

	fs, err := c.createFileService(ctx, metadata.ServiceType_CN, "", false, 0)
	assert.NoError(t, err)
	assert.NotNil(t, fs)
	if fs != nil {
		t.Cleanup(func() { fs.Close(ctx) })
	}
}

func TestTestingFileServiceFactoryIsolatesTmpOwners(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	for _, explicit := range []bool{false, true} {
		t.Run(fmt.Sprintf("explicit-parent=%t", explicit), func(t *testing.T) {
			parent := filepath.Join(root, t.Name())
			cfg := &ServiceConfig{DataDir: parent}
			tmpParent := ""
			if explicit {
				tmpParent = filepath.Join(parent, "configured")
			}
			cfg.FileServices = []fileservice.Config{
				{Name: defines.LocalFileServiceName, Backend: "MEM"},
				{Name: defines.SharedFileServiceName, Backend: "MEM"},
				{Name: defines.ETLFileServiceName, Backend: "DISK-ETL"},
				{Name: defines.TmpFileServiceName, Backend: "DISK-TMP", DataDir: tmpParent},
			}
			first, err := cfg.createFileService(ctx, metadata.ServiceType_CN, "first", true, 0)
			require.NoError(t, err)
			firstClosed := false
			t.Cleanup(func() {
				if !firstClosed {
					first.Close(ctx)
				}
			})
			second, err := cfg.createFileService(ctx, metadata.ServiceType_CN, "second", true, 1)
			require.NoError(t, err)
			t.Cleanup(func() { second.Close(ctx) })
			firstTmp, err := fileservice.Get[*fileservice.TmpFileService](first, defines.TmpFileServiceName)
			require.NoError(t, err)
			secondTmp, err := fileservice.Get[*fileservice.TmpFileService](second, defines.TmpFileServiceName)
			require.NoError(t, err)
			write := func(fs fileservice.FileService, name string) {
				t.Helper()
				require.NoError(t, fs.Write(ctx, fileservice.IOVector{
					FilePath: name, Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
				}))
			}
			write(firstTmp, "first-only")
			_, err = secondTmp.StatFile(ctx, "first-only")
			require.Error(t, err)
			first.Close(ctx)
			firstClosed = true
			write(secondTmp, "still-running")

			// The same logical position reuses its root on operator restart.
			restarted, err := cfg.createFileService(ctx, metadata.ServiceType_CN, "new-uuid", true, 0)
			require.NoError(t, err)
			t.Cleanup(func() { restarted.Close(ctx) })
			restartedTmp, err := fileservice.Get[*fileservice.TmpFileService](restarted, defines.TmpFileServiceName)
			require.NoError(t, err)
			_, err = restartedTmp.StatFile(ctx, "first-only")
			require.NoError(t, err)
		})
	}
}

func TestResolveGossipSeedAddresses(t *testing.T) {
	// An overlong DNS label fails locally, including with wildcard resolvers.
	unresolvable := strings.Repeat("a", 64) + ".invalid:32001"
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
			[]string{"localhost:32001", unresolvable},
			[]string{"127.0.0.1:32001", unresolvable},
			nil,
		},
	}

	for _, tt := range tests {
		cfg := ServiceConfig{
			LogService: logservice.Config{
				GossipSeedAddresses: tt.addrs,
			},
		}
		err := cfg.resolveGossipSeedAddresses()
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
	cfg := &ServiceConfig{}
	err := parseFromString(data, cfg)
	assert.NoError(t, err)
	assert.NoError(t, cfg.validate())
	assert.NoError(t, cfg.resolveGossipSeedAddresses())
	assert.Equal(t, 1, len(cfg.LogService.GossipSeedAddresses))
	assert.Equal(t, "127.0.0.1:32002", cfg.LogService.GossipSeedAddresses[0])
}

func TestDumpCommonConfig(t *testing.T) {
	cfg1 := newServiceConfig()
	_, err := dumpCommonConfig(cfg1)
	assert.NoError(t, err)
}

func TestMongoDBEnableDefaultAndExplicitDisable(t *testing.T) {
	cfg := newServiceConfig()
	require.True(t, cfg.CN.Frontend.MongoDB.Enable)

	require.NoError(t, parseFromString("[cn.frontend.mongodb]\nenable = false\n", &cfg))
	cfg.CN.Frontend.SetDefaultValues()
	require.False(t, cfg.CN.Frontend.MongoDB.Enable)
}

func TestMongoDBProgrammaticOptOutSurvivesCNDefaulting(t *testing.T) {
	op := &operator{cfg: newServiceConfig()}
	require.True(t, op.cfg.CN.Frontend.MongoDB.Enable)

	// Model the public WithPreStart callback path.
	op.Adjust(func(cfg *ServiceConfig) {
		cfg.CN.Frontend.MongoDB.Enable = false
	})

	serviceCfg := op.GetServiceConfig()
	cfg := serviceCfg.getCNServiceConfig()
	cfg.SetDefaultValue()
	cfg.Frontend.SetDefaultValues()
	require.False(t, cfg.Frontend.MongoDB.Enable)
}
