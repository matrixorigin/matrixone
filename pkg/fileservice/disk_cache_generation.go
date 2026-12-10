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
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"
)

const (
	diskCacheLive      = ".mo-cache-live-v1"
	diskCacheDiscarded = ".mo-cache-discarded-v1"
	diskCacheClean     = "clean-shutdown"
)

// Only these private directories belong to the generation manager. Legacy
// cache files are neither opened nor removed here.
type diskCacheGeneration struct {
	root      string
	lock      *os.File
	closeOnce sync.Once
	done      chan struct{}
}

func newFileServiceDiskCache(
	ctx context.Context, config CacheConfig, counters []*perfcounter.CounterSet, name string,
) (*DiskCache, error) {
	root := *config.DiskPath
	if err := os.MkdirAll(root, 0755); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, ".mo-cache-lock-v1"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	owned := true
	defer func() {
		if owned {
			_ = lock.Close()
		}
	}()
	// Never remove this file: every opener must lock the same inode, also
	// when a previous Close timed out and is still draining.
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.Join(moerr.NewInternalErrorNoCtxf("cannot lock disk cache %q", root), err)
	}

	g := &diskCacheGeneration{root: root, lock: lock, done: make(chan struct{})}
	live := filepath.Join(root, diskCacheLive)
	if info, err := os.Lstat(live); err == nil && !info.IsDir() {
		return nil, moerr.NewInternalErrorNoCtxf("disk cache generation %q is not a directory", live)
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	// Consume a clean generation's proof durably before serving even one
	// cached byte. If this fails, do not start a service that can mutate the
	// source and leave a potentially reusable proof behind.
	proof := filepath.Join(live, diskCacheClean)
	info, err := os.Lstat(proof)
	if err == nil && !info.Mode().IsRegular() {
		return nil, moerr.NewInternalErrorNoCtxf("invalid disk cache clean shutdown proof %q", proof)
	}
	switch {
	case err == nil:
		if err := os.Remove(proof); err != nil {
			return nil, err
		}
		if err := syncCacheDirectory(live); err != nil {
			return nil, err
		}
	case os.IsNotExist(err):
		// One fixed discard slot bounds disk usage. The active directory is
		// empty before it can serve reads; reclamation is off startup's path.
		err = os.Rename(live, filepath.Join(root, diskCacheDiscarded))
		if err != nil && !os.IsNotExist(err) {
			// No trust proof exists, so bypassing the disk cache is safe.
			// Try to reclaim the previous discard under the same lock.
			owned = false
			go func() {
				defer lock.Close()
				g.removeDiscarded()
			}()
			logutil.Warn("disk cache bypassed: cannot isolate unverified generation",
				zap.String("cache-path", root), zap.Error(err))
			return nil, nil
		}
		if err == nil {
			// Do not recreate live until the rename is durable.
			if err := syncCacheDirectory(root); err != nil {
				return nil, err
			}
		}
	default:
		return nil, err
	}
	cache, err := newDiskCacheWithDownloadWait(ctx, live,
		fscache.ConstCapacity(int64(*config.DiskCapacity)), counters, true,
		nil, name, config.diskDownloadMaxExtraWait(), g)
	if err == nil {
		owned = false
	}
	return cache, err
}

func syncCacheDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (g *diskCacheGeneration) removeDiscarded() {
	if err := os.RemoveAll(filepath.Join(g.root, diskCacheDiscarded)); err != nil {
		logutil.Warn("cannot reclaim discarded disk cache",
			zap.String("cache-path", g.root), zap.Error(err))
	}
}

// Admit mutations before touching authoritative storage. Even a completed
// mutation makes this generation cold on restart: do not rely on the power-
// loss durability of each optional cache unlink (including implicit absence
// after eviction). There is no added filesystem I/O on the delete/read paths.
func (d *DiskCache) beginSourceMutation() (func(), error) {
	if d == nil || d.generation == nil {
		return func() {}, nil
	}
	p := &d.updatingPaths
	p.L.Lock()
	defer p.L.Unlock()
	if d.closed.Load() {
		return nil, moerr.NewInternalErrorNoCtx("file service disk cache is closed")
	}
	p.sourceMutated = true
	p.sourceMutations++
	return func() {
		p.L.Lock()
		p.sourceMutations--
		p.Broadcast()
		p.L.Unlock()
	}, nil
}

func (d *DiskCache) finishGeneration() {
	g := d.generation
	defer close(g.done)
	defer g.lock.Close()
	d.drain(context.Background())
	p := &d.updatingPaths
	p.L.Lock()
	for len(p.m) != 0 || p.sourceMutations != 0 {
		p.Wait()
	}
	reusable := !p.sourceMutated && d.retiredPaths.Load() == 0
	p.L.Unlock()
	if !reusable {
		return
	}
	// Only the clean close owner can create this marker. Its absence is the
	// fallback if creation or persistence fails.
	f, err := os.OpenFile(filepath.Join(d.path, diskCacheClean), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		err = errors.Join(f.Close(), syncCacheDirectory(d.path))
	}
	if err != nil {
		logutil.Warn("cannot preserve disk cache on close",
			zap.String("cache-path", d.path), zap.Error(err))
	}
}
