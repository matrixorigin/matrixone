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
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// pageCacheDropRecorder replaces readPageCacheDropper for one test and records
// the drops issued for files under root (other tests may run in parallel).
type pageCacheDropRecorder struct {
	root string
	mu   sync.Mutex
	hits []string
}

func recordReadPageCacheDrops(t *testing.T, root string) *pageCacheDropRecorder {
	rec := &pageCacheDropRecorder{root: root}
	prev := readPageCacheDropper
	readPageCacheDropper = func(file *os.File, offset int64, length int64) {
		if file != nil && strings.HasPrefix(file.Name(), root) {
			rec.mu.Lock()
			rec.hits = append(rec.hits, file.Name())
			rec.mu.Unlock()
		}
		prev(file, offset, length)
	}
	t.Cleanup(func() { readPageCacheDropper = prev })
	return rec
}

func (r *pageCacheDropRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.hits)
}

func (r *pageCacheDropRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hits = nil
}

// readEveryWay reads path through each LocalFS read path that may drop the
// page cache, and checks the bytes it gets back.
func readEveryWay(t *testing.T, ctx context.Context, fs *LocalFS, path string, content []byte) {
	const off, size = 100, 5000
	want := content[off : off+size]

	// plain Data entry
	vec := &IOVector{
		FilePath: path,
		Policy:   SkipAllCache,
		Entries:  []IOEntry{{Offset: off, Size: size}},
	}
	require.NoError(t, fs.Read(ctx, vec))
	require.Equal(t, want, vec.Entries[0].Data)
	vec.Release()

	// WriterForRead, with and without ToCacheData
	for _, toCache := range []bool{false, true} {
		var buf bytes.Buffer
		e := IOEntry{Offset: off, Size: size, WriterForRead: &buf}
		if toCache {
			e.ToCacheData = CacheOriginalData
		}
		vec = &IOVector{FilePath: path, Policy: SkipAllCache, Entries: []IOEntry{e}}
		require.NoError(t, fs.Read(ctx, vec))
		require.Equal(t, want, buf.Bytes())
		vec.Release()
	}

	// ReadCloserForRead, with and without ToCacheData
	for _, toCache := range []bool{false, true} {
		var rc io.ReadCloser
		e := IOEntry{Offset: off, Size: size, ReadCloserForRead: &rc}
		if toCache {
			e.ToCacheData = CacheOriginalData
		}
		vec = &IOVector{FilePath: path, Policy: SkipAllCache, Entries: []IOEntry{e}}
		require.NoError(t, fs.Read(ctx, vec))
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, want, got)
		vec.Release()
	}

	// whole-file reader
	r, err := fs.NewReader(ctx, path)
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, content, got)
}

func TestLocalFSPageCacheOnRead(t *testing.T) {
	ctx := context.Background()
	content := make([]byte, 3*_BlockContentSize+123)
	for i := range content {
		content[i] = byte(i * 7)
	}

	for _, backend := range []string{diskFileServiceBackend, diskV2FileServiceBackend} {
		for _, drop := range []bool{false, true} {
			name := backend
			if drop {
				name += "/drop"
			} else {
				name += "/keep"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				fs, err := NewFileService(ctx, Config{
					Name:                "local",
					Backend:             backend,
					DataDir:             dir,
					Cache:               DisabledCacheConfig,
					DropPageCacheOnRead: drop,
				}, nil)
				require.NoError(t, err)
				defer fs.Close(ctx)
				local := fs.(*LocalFS)
				require.Equal(t, drop, local.dropPageCacheOnRead)

				require.NoError(t, local.Write(ctx, IOVector{
					FilePath: "obj",
					Entries:  []IOEntry{{Size: int64(len(content)), Data: content}},
				}))

				rec := recordReadPageCacheDrops(t, dir)
				readEveryWay(t, ctx, local, "obj", content)
				if drop {
					// one drop per read: Data, 2x WriterForRead,
					// 2x ReadCloserForRead, NewReader
					require.Equal(t, 6, rec.count())
					want := filepath.Join(dir, "obj")
					for _, name := range rec.hits {
						require.Equal(t, want, name)
					}
				} else {
					require.Zero(t, rec.count())
				}

				// the setter flips the behavior of a live LocalFS
				rec.reset()
				local.SetDropPageCacheOnRead(!drop)
				readEveryWay(t, ctx, local, "obj", content)
				if drop {
					require.Zero(t, rec.count())
				} else {
					require.Equal(t, 6, rec.count())
				}
			})
		}
	}
}

func TestLocalFSKeepsPageCacheByDefault(t *testing.T) {
	ctx := context.Background()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	require.False(t, fs.dropPageCacheOnRead)
	fs2, err := NewLocalFS2(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs2.Close(ctx)
	require.False(t, fs2.dropPageCacheOnRead)
}
