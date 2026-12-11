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
		if errors.Is(err, unix.EWOULDBLOCK) {
			logutil.Warn("disk cache bypassed: directory already in use", zap.String("cache-path", root))
			return nil, nil
		}
		return nil, errors.Join(moerr.NewInternalErrorNoCtxf("cannot lock disk cache %q", root), err)
	}

	g := &diskCacheGeneration{root: root, lock: lock, done: make(chan struct{})}
	live := filepath.Join(root, diskCacheLive)
	if info, err := os.Lstat(live); err == nil && !info.IsDir() {
		return nil, moerr.NewInternalErrorNoCtxf("disk cache generation %q is not a directory", live)
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	// A peer can replace source objects even after our clean shutdown.
	// Never open another generation's bytes. Keep just one discard slot.
	err = os.Rename(live, filepath.Join(root, diskCacheDiscarded))
	if err != nil && !os.IsNotExist(err) {
		owned = false
		go func() {
			defer lock.Close()
			g.removeDiscarded()
		}()
		logutil.Warn("disk cache bypassed: cannot isolate previous generation",
			zap.String("cache-path", root), zap.Error(err))
		return nil, nil
	}
	if err == nil {
		if err := syncCacheDirectory(root); err != nil {
			return nil, err
		}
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

// Keep the directory lease until admitted source mutations finish their
// cache invalidations, including if Close returns early on cancellation.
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
	p.L.Unlock()
}
