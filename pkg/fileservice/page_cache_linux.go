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

//go:build linux

package fileservice

import (
	"os"
	"sync"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// pageCacheAdvise advises the kernel to drop the page cache of [offset, offset+length) of
// fd, or from offset to the end when length is 0. Tests replace it.
var pageCacheAdvise atomic.Pointer[func(fd int, offset, length int64)]

func init() {
	advise := func(fd int, offset, length int64) {
		_ = unix.Fadvise(fd, offset, length, unix.FADV_DONTNEED)
	}
	pageCacheAdvise.Store(&advise)
}

// pageCacheDropsMax is the most page-cache advice queued for the background goroutine;
// advice that finds the queue full is dropped.
const pageCacheDropsMax = 64

// pageCacheDrop is a page-cache advice for the file at path whose device and inode are
// dev and ino.
type pageCacheDrop struct {
	path           string
	dev, ino       uint64
	offset, length int64
}

var pageCacheDrops struct {
	once sync.Once
	ch   chan pageCacheDrop
}

// fadviseDontNeed is fadviseDontNeedPath for the path file was opened at.
func fadviseDontNeed(file *os.File, offset int64, length int64) {
	if file == nil {
		return
	}
	info, err := file.Stat()
	if err != nil {
		return
	}
	queuePageCacheDrop(file.Name(), info, offset, length)
}

// fadviseDontNeedPath queues the advice to drop the page cache of [offset,
// offset+length) of the file at path, or from offset to the end when length is 0, for a
// background goroutine, and returns: FADV_DONTNEED may block in the kernel
// (lru_add_drain_all drains the per-CPU LRU caches of every CPU under a global mutex).
// Queued advice holds no descriptor: the goroutine opens the file when it gives it, and
// gives none when path no longer names the file it named when the advice was queued.
func fadviseDontNeedPath(path string, offset int64, length int64) {
	info, err := os.Stat(path)
	if err != nil {
		return
	}
	queuePageCacheDrop(path, info, offset, length)
}

// queuePageCacheDrop queues the advice for the file at path that info describes.
func queuePageCacheDrop(path string, info os.FileInfo, offset, length int64) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	pageCacheDrops.once.Do(func() {
		pageCacheDrops.ch = make(chan pageCacheDrop, pageCacheDropsMax)
		go dropPageCaches(pageCacheDrops.ch)
	})
	select {
	case pageCacheDrops.ch <- pageCacheDrop{path: path, dev: uint64(st.Dev), ino: st.Ino, offset: offset, length: length}:
	default:
	}
}

// dropPageCaches gives the advice queued on ch.
func dropPageCaches(ch <-chan pageCacheDrop) {
	for d := range ch {
		fd, err := unix.Open(d.path, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			continue
		}
		var st unix.Stat_t
		if unix.Fstat(fd, &st) == nil && uint64(st.Dev) == d.dev && st.Ino == d.ino {
			(*pageCacheAdvise.Load())(fd, d.offset, d.length)
		}
		_ = unix.Close(fd)
	}
}
