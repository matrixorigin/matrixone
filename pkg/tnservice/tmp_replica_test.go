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

package tnservice

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver/logservicedriver"
	"github.com/stretchr/testify/require"
)

func TestTAEReplicaRestartPreservesStoreTmp(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	tmp, err := fileservice.NewTestTmpFileService(defines.TmpFileServiceName, t.TempDir(), 10*time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { tmp.Close(context.Background()) })
	seen := make(chan string, 8)
	app, err := tmp.GetOrCreateApp(&fileservice.AppConfig{
		Name: "replica-probe",
		GCFn: func(name string, _ fileservice.FileService) (bool, error) {
			select {
			case seen <- name:
			default:
			}
			return false, nil
		},
	})
	require.NoError(t, err)
	probe := func(name string) {
		t.Helper()
		require.NoError(t, app.Write(ctx, fileservice.IOVector{
			FilePath: name, Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
		}))
		for {
			select {
			case got := <-seen:
				if got == name {
					return
				}
			case <-ctx.Done():
				t.Fatalf("TMP GC did not process %s: %v", name, ctx.Err())
			}
		}
	}
	factory := func(name string) (*fileservice.FileServices, error) {
		local, err := fileservice.NewMemoryFS(defines.LocalFileServiceName, fileservice.DisabledCacheConfig, nil)
		if err != nil {
			return nil, err
		}
		shared, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
		if err != nil {
			return nil, err
		}
		return fileservice.NewFileServices(name, local, shared, tmp)
	}
	runTNStoreTestWithFileServiceFactory(t, func(s *store) {
		ioutil.Start("u1")
		t.Cleanup(func() { ioutil.Stop("u1") })
		_, walFactory := logservicedriver.NewMockServiceAndClientFactory()
		s.options.logServiceClientFactory = func(metadata.TNShard) (logservice.Client, error) {
			return walFactory(ctx)
		}
		s.cfg.Txn.Storage.Backend = StorageTAE
		s.cfg.Txn.Storage.dataDir = t.TempDir()
		shard := newTestTNShard(1, 2, 3)
		require.NoError(t, s.StartTNReplica(shard))
		require.NoError(t, s.getReplica(shard.ShardID).waitStarted(ctx))
		probe("before")
		require.NoError(t, s.CloseTNReplica(shard))
		probe("after")
		require.NoError(t, s.StartTNReplica(shard))
		require.NoError(t, s.getReplica(shard.ShardID).waitStarted(ctx))
	}, factory)
}
