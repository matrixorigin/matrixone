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

package fileservice

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

type blockingSparseStorage struct {
	ObjectStorage
	firstStarted  chan struct{}
	secondStarted chan struct{}
	releaseFirst  <-chan struct{}
	far           int64
}

func (s *blockingSparseStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	if min != nil {
		switch *min {
		case 0:
			close(s.firstStarted)
			select {
			case <-s.releaseFirst:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case s.far:
			close(s.secondStarted)
		}
	}
	return s.ObjectStorage.Read(ctx, key, min, max)
}

func TestS3FSSparseRangesStartTogether(t *testing.T) {
	const far = 9 << 20
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{
		Name: "s3", Endpoint: "disk", Bucket: t.TempDir(),
	}, CacheConfig{
		DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](32 << 20),
		MemoryCapacity: ptrTo[toml.ByteSize](0),
	}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	data := make([]byte, far+1)
	data[0], data[far] = 'a', 'b'
	require.NoError(t, fs.Write(ctx, IOVector{
		FilePath: "object", Entries: []IOEntry{{Size: int64(len(data)), Data: data}},
		Policy: SkipDiskCache | SkipMemoryCache,
	}))
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	storage := &blockingSparseStorage{
		ObjectStorage: fs.storage, firstStarted: make(chan struct{}),
		secondStarted: make(chan struct{}), releaseFirst: release, far: far,
	}
	fs.storage = storage
	vector := &IOVector{FilePath: "object", Policy: SkipAllCache,
		Entries: []IOEntry{{Offset: 0, Size: 1}, {Offset: far, Size: 1}}}
	defer vector.Release()
	done := make(chan error, 1)
	go func() { done <- fs.Read(ctx, vector) }()
	select {
	case <-storage.firstStarted:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("first sparse range did not start")
	}
	select {
	case <-storage.secondStarted:
	case <-time.After(3 * time.Second):
		cancel()
		unblock()
		<-done
		t.Fatal("second sparse range waited for the first")
	}
	unblock()
	require.NoError(t, <-done)
	require.Equal(t, []byte{'a'}, vector.Entries[0].Data)
	require.Equal(t, []byte{'b'}, vector.Entries[1].Data)
}
