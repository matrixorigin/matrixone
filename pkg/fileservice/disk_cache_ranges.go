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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	pathpkg "path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

type rangeCacheStripe struct {
	sync.RWMutex
	epoch atomic.Uint64
}

// No permanent tombstone per deleted object. A collision can discard an
// unrelated in-flight fill, but never invalidates its published files.
type rangeCacheFence struct {
	stripe *rangeCacheStripe
	epoch  uint64
}

func (d *DiskCache) rangeFence(path string) rangeCacheFence {
	s := &d.rangeStripes[diskCacheShardNumber(pathpkg.Clean(path))]
	return rangeCacheFence{s, s.epoch.Load()}
}

func (f rangeCacheFence) current() bool { return f.stripe.epoch.Load() == f.epoch }

const rangeDirPrefix = "ranges-"

// Group exactly one object's entries, independently of loadCache's progress.
// The old flat range filenames are never read (they still age out via FIFO).
// Whole-object filenames and storage objects are unchanged.
func (d *DiskCache) rangeDir(path string) string {
	path = pathpkg.Clean(path)
	sum := sha256.Sum256([]byte(path))
	return filepath.Join(d.path, diskCacheShard(path), rangeDirPrefix+hex.EncodeToString(sum[:]))
}

func (d *DiskCache) deleteRanges(ctx context.Context, path string) error {
	stripe := d.rangeFence(path).stripe
	stripe.Lock()
	defer stripe.Unlock()
	// A read starting during the directory walk can still obtain old bytes.
	// Advance only after unlinking, before releasing waiting publishers.
	defer stripe.epoch.Add(1)
	dir := d.rangeDir(path)
	f, err := os.Open(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := f.Readdirnames(128)
		for _, name := range names {
			if !strings.HasSuffix(name, cacheFileSuffix) {
				continue // Private temp files stay owned by their writers.
			}
			key := filepath.Join(dir, name)
			if err := os.Remove(key); err != nil && !os.IsNotExist(err) {
				return err
			}
			d.updatingPaths.L.Lock()
			d.invalidatePathReadsLocked(key)
			d.updatingPaths.L.Unlock()
			d.cache.Delete(ctx, key)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	d.removeEmptyDirectory(dir)
	return nil
}
