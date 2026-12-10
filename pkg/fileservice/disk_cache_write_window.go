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

package fileservice

import (
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
)

const cacheFileWriteWindow = int64(32 << 20)

// Share the dirty-page bound across the range caches of the process, including
// the temporary files that have not reached their publisher yet.
var processCacheWriteBudget = cacheWriteBudget{limit: 1 << 30}

type cacheWriteBudget struct {
	limit int64
	used  atomic.Int64
}

func (b *cacheWriteBudget) take(n int64) bool {
	for used := b.used.Load(); n <= b.limit-used; used = b.used.Load() {
		if b.used.CompareAndSwap(used, used+n) {
			return true
		}
	}
	return false
}

// cacheFileWriter owns the dirty-page reservation of a temporary range file.
// A whole-object fill may write several disjoint ranges concurrently. Charge
// before writing, and return the reservation only once the pages are clean.
// Never wait for another file's reservation: the source of a fill can itself
// depend on another fill. If syncing our own writes cannot make room, skip
// this optional cache fill and let its readers obtain their own bytes.
type cacheFileWriter struct {
	file     *os.File
	budget   *cacheWriteBudget
	fileSync func(*os.File) error
	mu       sync.Mutex
	dirty    int64
	offset   int64
}

func (w *cacheFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.writeAt(p, w.offset)
	w.offset += int64(n)
	return n, err
}

func (w *cacheFileWriter) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeAt(p, off)
}

func (w *cacheFileWriter) writeAt(p []byte, off int64) (n int, err error) {
	page := int64(os.Getpagesize())
	window := min(cacheFileWriteWindow, w.budget.limit) / page * page
	for len(p) > 0 {
		// Charge whole pages, even for partial or overlapping writes. A
		// conservative overcount is preferable to unaccounted dirty pages.
		inPage := off % page
		if window-w.dirty <= inPage {
			if err := w.flush(); err != nil {
				return n, err
			}
		}
		if window <= inPage {
			return n, errStagingFull
		}
		size := min(int64(len(p)), window-w.dirty-inPage)
		charge := (inPage + size + page - 1) / page * page
		if !w.budget.take(charge) {
			if err := w.flush(); err != nil {
				return n, err
			}
			if !w.budget.take(charge) {
				return n, errStagingFull
			}
		}
		w.dirty += charge
		written, err := w.file.WriteAt(p[:size], off)
		n += written
		if err != nil {
			return n, err
		}
		if int64(written) != size {
			return n, io.ErrShortWrite
		}
		off += size
		p = p[size:]
	}
	return n, nil
}

// flush is called under mu, before another write into a full window.
func (w *cacheFileWriter) flush() error {
	if w.dirty == 0 {
		return nil
	}
	if w.fileSync != nil {
		return w.sync(func() error { return w.fileSync(w.file) })
	}
	return w.sync(w.file.Sync)
}

// sync also serves the publisher's final fsync, after all writers have left.
func (w *cacheFileWriter) sync(syncFile func() error) error {
	if err := syncFile(); err != nil {
		return err
	}
	w.release()
	return nil
}

func (w *cacheFileWriter) release() {
	w.budget.used.Add(-w.dirty)
	w.dirty = 0
}

// cleanup is called exactly once, after the copy or the publication ends.
// An unpublished file is discarded rather than synced. Its reader may still
// hold the unlinked file open, so retain the dirty-page charge until that file
// descriptor is closed. Successful publication already released it in sync.
func (w *cacheFileWriter) cleanup(download *objectDownload) error {
	return w.cleanupWithRemove(download, os.Remove)
}

func (w *cacheFileWriter) cleanupWithRemove(download *objectDownload, remove func(string) error) error {
	// Try removal before closing the writer, so a failed unlink can still be
	// followed by a sync on the original file descriptor. Closing a linked
	// dirty file alone is not evidence that its dirty pages were reclaimed.
	removeErr := remove(w.file.Name())
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	var syncErr error
	if removeErr != nil && w.dirty != 0 {
		syncErr = w.flush()
	}
	closeErr := w.file.Close()
	if errors.Is(closeErr, os.ErrClosed) {
		closeErr = nil
	}
	if removeErr == nil {
		if w.dirty != 0 && download != nil {
			download.releaseWritebackWhenClosed(w.release)
		} else {
			w.release()
		}
	}
	// If both unlink and sync fail, the file may remain linked and dirty.
	// Conservatively retain its charge rather than admit unbounded writes on
	// a failing filesystem. A process restart resets the optional cache budget.
	return errors.Join(removeErr, syncErr, closeErr)
}
