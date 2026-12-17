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

// pageCacheDrop is a page-cache advice for a duplicate of a file's descriptor, which the
// background goroutine closes.
type pageCacheDrop struct {
	fd             int
	offset, length int64
}

var pageCacheDrops struct {
	once sync.Once
	ch   chan pageCacheDrop
}

// fadviseDontNeed queues the advice to drop the page cache of [offset, offset+length) of
// file, or from offset to the end when length is 0, for a background goroutine, and
// returns: FADV_DONTNEED may block in the kernel (lru_add_drain_all drains the per-CPU
// LRU caches of every CPU under a global mutex).
func fadviseDontNeed(file *os.File, offset int64, length int64) {
	if file == nil {
		return
	}
	pageCacheDrops.once.Do(func() {
		pageCacheDrops.ch = make(chan pageCacheDrop, pageCacheDropsMax)
		go dropPageCaches(pageCacheDrops.ch)
	})
	if len(pageCacheDrops.ch) == cap(pageCacheDrops.ch) {
		return
	}
	fd, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return
	}
	select {
	case pageCacheDrops.ch <- pageCacheDrop{fd: fd, offset: offset, length: length}:
	default:
		_ = unix.Close(fd)
	}
}

// dropPageCaches gives the advice queued on ch.
func dropPageCaches(ch <-chan pageCacheDrop) {
	for d := range ch {
		(*pageCacheAdvise.Load())(d.fd, d.offset, d.length)
		_ = unix.Close(d.fd)
	}
}
