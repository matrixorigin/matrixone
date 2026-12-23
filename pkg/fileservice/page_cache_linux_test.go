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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// adviseKernel gives page-cache advice to the kernel, as outside tests.
var adviseKernel func(fd int, offset, length int64)

// One goroutine gives the advice of the whole process, in order, and the kernel can take
// seconds for each (#35003). So no test's reads and writes advise the kernel: advice queued
// by one of them would hold up the advice another test waits for.
func init() {
	adviseKernel = *pageCacheAdvise.Load()
	none := func(fd int, offset, length int64) {}
	pageCacheAdvise.Store(&none)
}

// The advice for a file leaves its bytes as they are.
func TestPageCacheAdviceKeepsFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	data := []byte(strings.Repeat("page", 4096))
	require.NoError(t, os.WriteFile(path, data, 0644))
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	adviseKernel(int(f.Fd()), 0, 0)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, data, got)
}

// givenAdvice is page-cache advice given: the path and inode of its file, and its bytes.
type givenAdvice struct {
	path           string
	ino            uint64
	offset, length int64
}

// hookPageCacheAdvice reports each page-cache advice given on given, and blocks the
// advice stall accepts until release is called.
func hookPageCacheAdvice(t *testing.T, stall func(givenAdvice) bool) (given chan givenAdvice, release func()) {
	given = make(chan givenAdvice, 1024)
	gate := make(chan struct{})
	prev := pageCacheAdvise.Load()
	hook := func(fd int, offset, length int64) {
		a := givenAdvice{offset: offset, length: length}
		a.path, _ = os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
		var st unix.Stat_t
		if unix.Fstat(fd, &st) == nil {
			a.ino = st.Ino
		}
		given <- a
		if stall != nil && stall(a) {
			<-gate
		}
	}
	pageCacheAdvise.Store(&hook)
	release = sync.OnceFunc(func() { close(gate) })
	t.Cleanup(func() {
		release()
		pageCacheAdvise.Store(prev)
	})
	return given, release
}

// waitAdvice waits for advice ok accepts, failing with msg when none is given.
func waitAdvice(t *testing.T, given chan givenAdvice, ok func(givenAdvice) bool, msg string) {
	t.Helper()
	deadline := time.After(diskCacheLifecycleTestTimeout)
	for {
		select {
		case a := <-given:
			if ok(a) {
				return
			}
		case <-deadline:
			t.Fatal(msg)
		}
	}
}

func under(dir string) func(givenAdvice) bool {
	return func(a givenAdvice) bool { return strings.HasPrefix(a.path, dir+string(os.PathSeparator)) }
}

// advise queues the advice for the file at path, as a write that published it there.
func advise(path string) {
	fadviseDontNeedPublished(path, stagedFile(path), 0, 0)
}

func writeFiles(t *testing.T, paths ...string) {
	for _, p := range paths {
		require.NoError(t, os.WriteFile(p, make([]byte, 4096), 0644))
	}
}

// A read the disk cache serves returns while the page-cache advice for its cache file
// blocks in the kernel.
func TestDiskCacheHitDoesNotWaitForPageCacheAdvice(t *testing.T) {
	ctx := context.Background()
	fs, storage, data := newPrefetchRangeFS(t, 0, 64<<10)
	<-fs.diskCache.load.done
	require.Equal(t, data, readRangeOf(t, fs, 0, 0, int64(len(data))))
	reads := storage.reads.Load()

	inCache := under(fs.diskCache.path)
	hit := func(a givenAdvice) bool { return inCache(a) && a.offset == 0 && a.length == int64(len(data)) }
	given, _ := hookPageCacheAdvice(t, hit)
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
	waitAdvice(t, given, hit, "the disk cache hit gives no page-cache advice for its cache file")
}

// Advice queued behind a blocked advice holds no descriptor of its file, so a file removed
// while its advice waits frees its blocks.
func TestQueuedPageCacheAdviceHoldsNoFile(t *testing.T) {
	dir := t.TempDir()
	blocking, queued := filepath.Join(dir, "blocking"), filepath.Join(dir, "queued")
	writeFiles(t, blocking, queued)
	given, release := hookPageCacheAdvice(t, func(a givenAdvice) bool { return a.path == blocking })
	advise(blocking)
	waitAdvice(t, given, func(a givenAdvice) bool { return a.path == blocking }, "the advice was not given")

	f, err := os.Open(queued)
	require.NoError(t, err)
	fadviseDontNeed(f, 0, 0)
	require.NoError(t, f.Close())
	require.NoError(t, os.Remove(queued))
	fds, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	for _, fd := range fds {
		target, _ := os.Readlink("/proc/self/fd/" + fd.Name())
		require.False(t, strings.HasPrefix(target, queued), "queued advice holds %s", target)
	}
	release()
}

// Advice queued for a file whose path another file replaces before the advice is given is
// not given to the file that replaced it.
func TestQueuedPageCacheAdviceSkipsReplacedFile(t *testing.T) {
	dir := t.TempDir()
	blocking, path, replacement := filepath.Join(dir, "blocking"), filepath.Join(dir, "file"), filepath.Join(dir, "replacement")
	writeFiles(t, blocking, path, replacement)
	given, release := hookPageCacheAdvice(t, func(a givenAdvice) bool { return a.path == blocking })
	advise(blocking)
	waitAdvice(t, given, func(a givenAdvice) bool { return a.path == blocking }, "the advice was not given")

	advise(path)
	info, err := os.Stat(replacement)
	require.NoError(t, err)
	replaced := info.Sys().(*syscall.Stat_t).Ino
	require.NoError(t, os.Rename(replacement, path))
	marker := filepath.Join(dir, "marker")
	writeFiles(t, marker)
	advise(marker)
	release()
	waitAdvice(t, given, func(a givenAdvice) bool {
		require.NotEqual(t, replaced, a.ino, "the advice is given to the file that replaced %s", path)
		return a.path == marker
	}, "the advice queued after it was not given")
}

// A write of S3FS to disk object storage gives the advice for the object it publishes.
func TestDiskObjectWriteGivesPageCacheAdvice(t *testing.T) {
	ctx := context.Background()
	bucket := t.TempDir()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: bucket},
		DisabledCacheConfig, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	given, _ := hookPageCacheAdvice(t, nil)
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "written", Entries: []IOEntry{{Size: 4096, Data: make([]byte, 4096)}}}))
	inBucket := under(bucket)
	waitAdvice(t, given, func(a givenAdvice) bool { return inBucket(a) && filepath.Base(a.path) == "written" },
		"the write gives no page-cache advice for the object it publishes")
}

// Advice for a published file is given to the file the write staged, not to one that
// replaced it at the published path before the advice was queued.
func TestPublishedPageCacheAdviceSkipsReplacedFile(t *testing.T) {
	dir := t.TempDir()
	tmp, path, replacement := filepath.Join(dir, "tmp"), filepath.Join(dir, "file"), filepath.Join(dir, "replacement")
	writeFiles(t, tmp, replacement)
	given, _ := hookPageCacheAdvice(t, nil)
	staged := stagedFile(tmp)
	require.NoError(t, os.Rename(tmp, path))
	info, err := os.Stat(replacement)
	require.NoError(t, err)
	replaced := info.Sys().(*syscall.Stat_t).Ino
	require.NoError(t, os.Rename(replacement, path))
	fadviseDontNeedPublished(path, staged, 0, 0)
	marker := filepath.Join(dir, "marker")
	writeFiles(t, marker)
	advise(marker)
	waitAdvice(t, given, func(a givenAdvice) bool {
		require.NotEqual(t, replaced, a.ino, "the advice is given to the file that replaced %s", path)
		return a.path == marker
	}, "the advice queued after it was not given")
}

// A LocalFS writer gives the advice for the file it publishes on close.
func TestLocalFSWriterGivesPageCacheAdvice(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	fs, err := NewLocalFS(ctx, "local", dir, DisabledCacheConfig, nil)
	require.NoError(t, err)
	given, _ := hookPageCacheAdvice(t, nil)
	w, err := fs.NewWriter(ctx, "written")
	require.NoError(t, err)
	_, err = w.Write(make([]byte, 4096))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	inDir := under(dir)
	waitAdvice(t, given, func(a givenAdvice) bool { return inDir(a) && filepath.Base(a.path) == "written" },
		"the write gives no page-cache advice for the file it publishes")
}

// Advice queued for a file is not given to a file that took its inode at its path: the
// queued file is rewritten in place, as a removed file's inode reused for a new one.
func TestQueuedPageCacheAdviceSkipsReusedInode(t *testing.T) {
	dir := t.TempDir()
	blocking, path := filepath.Join(dir, "blocking"), filepath.Join(dir, "file")
	writeFiles(t, blocking, path)
	given, release := hookPageCacheAdvice(t, func(a givenAdvice) bool { return a.path == blocking })
	advise(blocking)
	waitAdvice(t, given, func(a givenAdvice) bool { return a.path == blocking }, "the advice was not given")

	advise(path)
	require.NoError(t, os.WriteFile(path, make([]byte, 8192), 0644))
	marker := filepath.Join(dir, "marker")
	writeFiles(t, marker)
	advise(marker)
	release()
	waitAdvice(t, given, func(a givenAdvice) bool {
		require.NotEqual(t, path, a.path, "the advice is given to the file that took the inode of %s", path)
		return a.path == marker
	}, "the advice queued after it was not given")
}

// A FIFO that replaced the file queued advice is for neither blocks the advice queued
// after it nor is given the advice.
func TestQueuedPageCacheAdviceSkipsFIFO(t *testing.T) {
	dir := t.TempDir()
	blocking, path := filepath.Join(dir, "blocking"), filepath.Join(dir, "file")
	writeFiles(t, blocking, path)
	given, release := hookPageCacheAdvice(t, func(a givenAdvice) bool { return a.path == blocking })
	advise(blocking)
	waitAdvice(t, given, func(a givenAdvice) bool { return a.path == blocking }, "the advice was not given")

	advise(path)
	require.NoError(t, os.Remove(path))
	require.NoError(t, unix.Mkfifo(path, 0644))
	marker := filepath.Join(dir, "marker")
	writeFiles(t, marker)
	advise(marker)
	release()
	waitAdvice(t, given, func(a givenAdvice) bool {
		require.NotEqual(t, path, a.path, "the advice is given to the FIFO at %s", path)
		return a.path == marker
	}, "a FIFO at a queued path blocks the advice queued after it")
}
