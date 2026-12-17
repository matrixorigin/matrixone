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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// stallPageCacheAdvice makes the page-cache advice for the bytes [offset, offset+length) of
// a file under dir block until the returned release is called, and reports each such
// advice on entered. Other advice is given at once.
func stallPageCacheAdvice(t *testing.T, dir string, offset, length int64) (entered chan struct{}, release func()) {
	entered = make(chan struct{}, 1024)
	gate := make(chan struct{})
	prev := pageCacheAdvise.Load()
	stalled := func(fd int, off, n int64) {
		path, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
		if err == nil && strings.HasPrefix(path, dir+string(os.PathSeparator)) && off == offset && n == length {
			entered <- struct{}{}
			<-gate
		}
		(*prev)(fd, off, n)
	}
	pageCacheAdvise.Store(&stalled)
	var released bool
	release = func() {
		if !released {
			released = true
			close(gate)
		}
	}
	t.Cleanup(func() {
		release()
		pageCacheAdvise.Store(prev)
	})
	return entered, release
}

// A read the disk cache serves returns while the page-cache advice for its cache file
// blocks in the kernel.
func TestDiskCacheHitDoesNotWaitForPageCacheAdvice(t *testing.T) {
	ctx := context.Background()
	fs, storage, data := newPrefetchRangeFS(t, 0, 64<<10)
	<-fs.diskCache.load.done
	require.Equal(t, data, readRangeOf(t, fs, 0, 0, int64(len(data))))
	reads := storage.reads.Load()

	entered, _ := stallPageCacheAdvice(t, fs.diskCache.path, 0, int64(len(data)))
	vec := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache,
		Entries: []IOEntry{{Offset: 0, Size: int64(len(data))}}}
	done := make(chan error, 1)
	go func() { done <- fs.Read(ctx, vec) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("a disk cache hit waits for the page-cache advice")
	}
	defer vec.Release()
	require.Equal(t, data, vec.Entries[0].Data)
	require.Equal(t, reads, storage.reads.Load(), "the disk cache serves the read")
	select {
	case <-entered:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("the disk cache hit gives no page-cache advice for its cache file")
	}
}

// openFileTargets returns the targets of the descriptors the process holds.
func openFileTargets(t *testing.T) []string {
	entries, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	var targets []string
	for _, e := range entries {
		if target, err := os.Readlink("/proc/self/fd/" + e.Name()); err == nil {
			targets = append(targets, target)
		}
	}
	return targets
}

// Advice queued behind a blocked advice holds no descriptor of its file, so a file removed
// while its advice waits frees its blocks.
func TestQueuedPageCacheAdviceHoldsNoFile(t *testing.T) {
	dir := t.TempDir()
	blocking, queued := filepath.Join(dir, "blocking"), filepath.Join(dir, "queued")
	for _, path := range []string{blocking, queued} {
		require.NoError(t, os.WriteFile(path, make([]byte, 4096), 0644))
	}
	entered, release := stallPageCacheAdvice(t, dir, 0, 0)
	fadviseDontNeedPath(blocking, 0, 0)
	select {
	case <-entered:
	case <-time.After(diskCacheLifecycleTestTimeout):
		t.Fatal("the advice was not given")
	}
	f, err := os.Open(queued)
	require.NoError(t, err)
	fadviseDontNeed(f, 0, 0)
	require.NoError(t, f.Close())
	require.NoError(t, os.Remove(queued))
	for _, target := range openFileTargets(t) {
		require.False(t, strings.HasPrefix(target, queued), "queued advice holds %s", target)
	}
	release()
}
