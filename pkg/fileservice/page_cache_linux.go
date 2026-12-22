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
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// Page-cache advice (FADV_DONTNEED) drops the cached pages of a file a read or a write is
// done with. The call can block in the kernel (lru_add_drain_all drains the per-CPU LRU
// caches of every CPU under a global mutex), so the advice is queued for one background
// goroutine and the caller returns at once. Queued advice holds no descriptor: it names
// the file by path, device, inode, size and modification time, and the goroutine gives it
// only if the path still names that file. Advice that finds the queue full is dropped.

// pageCacheAdviceMax is the most advice queued.
const pageCacheAdviceMax = 64

// pageCacheAdvice is queued advice for the bytes [offset, offset+length) of the file at
// path that id identifies, or from offset to its end when length is 0.
type pageCacheAdvice struct {
	path           string
	id             pageCacheFileID
	offset, length int64
}

// pageCacheFileID identifies a file: a file that reuses the inode of a removed one differs
// in size or modification time.
type pageCacheFileID struct {
	dev, ino                  uint64
	size, mtimeSec, mtimeNsec int64
}

func pageCacheFileIDOf(st *syscall.Stat_t) pageCacheFileID {
	return pageCacheFileID{dev: uint64(st.Dev), ino: st.Ino, size: st.Size,
		mtimeSec: int64(st.Mtim.Sec), mtimeNsec: int64(st.Mtim.Nsec)}
}

type pageCacheQueue struct {
	ch      chan pageCacheAdvice
	running atomic.Bool
}

var pageCacheAdviceQueue = pageCacheQueue{ch: make(chan pageCacheAdvice, pageCacheAdviceMax)}

// pageCacheAdvise gives the advice for fd. Tests replace it.
var pageCacheAdvise atomic.Pointer[func(fd int, offset, length int64)]

func init() {
	advise := func(fd int, offset, length int64) {
		_ = unix.Fadvise(fd, offset, length, unix.FADV_DONTNEED)
	}
	pageCacheAdvise.Store(&advise)
}

// fadviseDontNeed queues the advice for the bytes of file, open at the path it was
// opened at.
func fadviseDontNeed(file *os.File, offset int64, length int64) {
	if file == nil || pageCacheAdviceFull() {
		return
	}
	if info, err := file.Stat(); err == nil {
		queuePageCacheAdvice(file.Name(), info, offset, length)
	}
}

// stagedFile returns the identity of the file a write staged at path, read before the
// write publishes it, or nil when no advice can be queued.
func stagedFile(path string) os.FileInfo {
	if pageCacheAdviceFull() {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil
	}
	return info
}

// fadviseDontNeedPublished queues advice after publication using the identity
// captured before the rename, either by stagedFile or the disk cache's own Stat.
func fadviseDontNeedPublished(path string, staged os.FileInfo, offset int64, length int64) {
	if staged != nil {
		queuePageCacheAdvice(path, staged, offset, length)
	}
}

func pageCacheAdviceFull() bool {
	ch := pageCacheAdviceQueue.ch
	return len(ch) == cap(ch)
}

func queuePageCacheAdvice(path string, info os.FileInfo, offset, length int64) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	pageCacheAdviceQueue.enqueue(pageCacheAdvice{path: path, id: pageCacheFileIDOf(st), offset: offset, length: length})
}

func (q *pageCacheQueue) enqueue(a pageCacheAdvice) {
	select {
	case q.ch <- a:
		if !q.running.Load() && q.running.CompareAndSwap(false, true) {
			go q.drain()
		}
	default:
	}
}

func (q *pageCacheQueue) drain() {
	for {
		select {
		case a := <-q.ch:
			a.give()
		default:
			if !q.releaseAndReclaim() {
				return
			}
		}
	}
}

// A producer can enqueue after the last receive but before we release
// ownership. Recheck after releasing so either we reclaim that work or
// another worker already owns it.
func (q *pageCacheQueue) releaseAndReclaim() bool {
	q.running.Store(false)
	return len(q.ch) != 0 && q.running.CompareAndSwap(false, true)
}

// Reopen without blocking on a FIFO and verify the file before giving advice.
func (a pageCacheAdvice) give() {
	fd, err := unix.Open(a.path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return
	}
	var st syscall.Stat_t
	if syscall.Fstat(fd, &st) == nil && st.Mode&syscall.S_IFMT == syscall.S_IFREG && pageCacheFileIDOf(&st) == a.id {
		(*pageCacheAdvise.Load())(fd, a.offset, a.length)
	}
	_ = unix.Close(fd)
}
