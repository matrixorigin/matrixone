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
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

type rangeCacheStripe struct {
	state atomic.Uint64
}

// A stripe generation keeps deletion state bounded without retaining one
// permanent tombstone per object. A collision can make other ranges in the
// same stripe cold; their files remain accounted by the normal disk-cache LRU.
type rangeCacheFence struct {
	stripe         *rangeCacheStripe
	epoch          uint64
	active         bool
	namespaceReady bool
}

func (d *DiskCache) rangeFence(path string) rangeCacheFence {
	path = canonicalFilePath(path)
	stripe := &d.rangeStripes[diskCacheShardNumber(path)]
	state := stripe.state.Load()
	return rangeCacheFence{
		stripe:         stripe,
		epoch:          state >> 1,
		active:         state&1 != 0,
		namespaceReady: d.rangeNamespaceInitialized.Load(),
	}
}

func (f rangeCacheFence) current() bool {
	return f.matchesGeneration()
}

func (f rangeCacheFence) matchesGeneration() bool {
	return !f.active && f.stripe != nil && f.stripe.state.Load() == f.epoch<<1
}

const (
	rangeDirPrefix             = "ranges-"
	rangeCacheStateFile        = ".range-cache-state"
	rangeCacheStateTempSuffix  = ".tmp"
	rangeCacheStateMagic       = "MORANGE1"
	rangeCacheStateHeaderBytes = len(rangeCacheStateMagic) + 16
	rangeCacheStateChecksumAt  = rangeCacheStateHeaderBytes + diskCacheShardCount*8
	// Account for the whole number of 4 KiB cache blocks occupied by the file.
	rangeCacheStateBytes = (rangeCacheStateChecksumAt + 4 + 4095) &^ 4095
)

// State is stored as one atomically replaced fixed-size file. The namespace
// makes missing or corrupt state fail cold instead of exposing an older range
// directory. An active bit left by a crash is recovered by advancing once;
// this lands on the generation that a completed delete would have selected.
func (d *DiskCache) loadRangeCacheState() error {
	if d.dirEntries {
		return nil
	}
	_ = os.Remove(d.rangeStatePath + rangeCacheStateTempSuffix)
	data, err := os.ReadFile(d.rangeStatePath)
	switch {
	case err == nil && validRangeCacheState(data):
		d.rangeStatePersistenceEnabled = true
		d.rangeStateStored.Store(true)
		copy(d.rangeNamespace[:], data[len(rangeCacheStateMagic):rangeCacheStateHeaderBytes])
		for i := range d.rangeStripes {
			state := binary.LittleEndian.Uint64(data[rangeCacheStateHeaderBytes+i*8:])
			if state&1 != 0 {
				epoch := state >> 1
				if epoch == ^uint64(0)>>1 {
					// Reusing an epoch could make a retired path visible again.
					if _, err := io.ReadFull(rand.Reader, d.rangeNamespace[:]); err != nil {
						return err
					}
					for j := range d.rangeStripes {
						d.rangeStripes[j].state.Store(0)
					}
					break
				}
				d.rangeStripes[i].state.Store((epoch + 1) << 1)
			} else {
				d.rangeStripes[i].state.Store(state)
			}
		}
		d.rangeNamespaceInitialized.Store(true)
		return nil
	case err != nil && !errors.Is(err, os.ErrNotExist):
		logutil.Warn("read disk-cache range state; starting a cold range namespace", zap.Error(err))
	}
	if _, err := io.ReadFull(rand.Reader, d.rangeNamespace[:]); err != nil {
		return err
	}
	for i := range d.rangeStripes {
		d.rangeStripes[i].state.Store(0)
	}
	if !d.rangeStatePersistenceEnabled {
		d.rangeNamespaceInitialized.Store(true)
	}
	return nil
}

// ensureRangeCacheState persists the cache namespace on its first range fill.
// Until then range reads stay cold and full-object-only users pay no disk or
// capacity cost for the generation metadata.
func (d *DiskCache) ensureRangeCacheState(ctx context.Context) error {
	if d.dirEntries {
		return nil
	}
	d.rangeStateMu.Lock()
	if d.rangeNamespaceInitialized.Load() {
		d.rangeStateMu.Unlock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		d.rangeStateMu.Unlock()
		return err
	}
	if !d.rangeStatePersistenceEnabled {
		d.rangeNamespaceInitialized.Store(true)
		d.rangeStateMu.Unlock()
		return nil
	}
	if err := d.writeRangeCacheState(false); err != nil {
		// A random namespace remains safe in this process; the cache just stays
		// cold after restart until its state can be persisted by a later delete.
		d.rangeNamespaceInitialized.Store(true)
		d.rangeStateMu.Unlock()
		logutil.Warn("persist disk-cache range namespace; ranges will be process-local", zap.Error(err))
		return nil
	}
	d.rangeStateStored.Store(true)
	d.rangeNamespaceInitialized.Store(true)
	d.rangeStateMu.Unlock()
	d.evictForRangeState(ctx)
	return nil
}

func (d *DiskCache) evictForRangeState(ctx context.Context) {
	if d.cache == nil {
		return
	}
	done := make(chan int64, 1)
	d.cache.Evict(ctx, done, 0)
	<-done
}

func validRangeCacheState(data []byte) bool {
	return len(data) == rangeCacheStateBytes &&
		string(data[:len(rangeCacheStateMagic)]) == rangeCacheStateMagic &&
		binary.LittleEndian.Uint32(data[rangeCacheStateChecksumAt:]) == crc32.ChecksumIEEE(data[:rangeCacheStateChecksumAt])
}

// writeRangeCacheState replaces one fixed-size state snapshot. Initialization
// may lose this cache-only metadata after a crash; delete transitions require
// durable mode before changing backing storage.
func (d *DiskCache) writeRangeCacheState(durable bool) error {
	data := make([]byte, rangeCacheStateBytes)
	copy(data, rangeCacheStateMagic)
	copy(data[len(rangeCacheStateMagic):rangeCacheStateHeaderBytes], d.rangeNamespace[:])
	for i := range d.rangeStripes {
		binary.LittleEndian.PutUint64(data[rangeCacheStateHeaderBytes+i*8:], d.rangeStripes[i].state.Load())
	}
	binary.LittleEndian.PutUint32(data[rangeCacheStateChecksumAt:], crc32.ChecksumIEEE(data[:rangeCacheStateChecksumAt]))

	tempPath := d.rangeStatePath + rangeCacheStateTempSuffix
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	n, writeErr := file.Write(data)
	if writeErr == nil && n != len(data) {
		writeErr = io.ErrShortWrite
	}
	var syncErr error
	if durable {
		syncErr = file.Sync()
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(tempPath)
		return err
	}
	if err := os.Rename(tempPath, d.rangeStatePath); err != nil {
		_ = os.Remove(tempPath)
		return err
	}
	if !durable {
		return nil
	}
	dir, err := os.Open(d.path)
	if err != nil {
		return err
	}
	syncErr = dir.Sync()
	closeErr = dir.Close()
	return errors.Join(syncErr, closeErr)
}

type rangeCacheDelete struct {
	d        *DiskCache
	stripes  []uint32
	finished atomic.Bool
}

// beginRangeDelete durably fences cached ranges before the backing object is
// deleted. It performs one bounded state-file replacement per DeletePaths
// call; it never walks cache directories or waits for a range publisher.
func (d *DiskCache) beginRangeDelete(ctx context.Context, paths []string) (*rangeCacheDelete, error) {
	canonical, err := canonicalFilePaths(paths)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d.dirEntries {
		return &rangeCacheDelete{d: d}, nil
	}

	seen := make(map[uint32]struct{}, len(canonical))
	stripes := make([]uint32, 0, len(canonical))
	for _, path := range canonical {
		stripe := diskCacheShardNumber(path)
		if _, ok := seen[stripe]; ok {
			continue
		}
		seen[stripe] = struct{}{}
		stripes = append(stripes, stripe)
	}
	if len(stripes) == 0 {
		return &rangeCacheDelete{d: d}, nil
	}

	d.rangeStateMu.Lock()
	if err := ctx.Err(); err != nil {
		d.rangeStateMu.Unlock()
		return nil, err
	}
	wasStored := d.rangeStateStored.Load()
	var changed []uint32
	oldStates := make(map[uint32]uint64, len(stripes))
	for _, index := range stripes {
		if d.rangeDeleteRefs[index] != 0 {
			continue
		}
		state := d.rangeStripes[index].state.Load()
		epoch := state >> 1
		if epoch >= (^uint64(0)>>1)-1 {
			for _, rollback := range changed {
				d.rangeStripes[rollback].state.Store(oldStates[rollback])
			}
			d.rangeStateMu.Unlock()
			return nil, moerr.NewInternalError(ctx, "disk-cache range generation exhausted")
		}
		oldStates[index] = state
		d.rangeStripes[index].state.Store(((epoch + 1) << 1) | 1)
		changed = append(changed, index)
	}
	if len(changed) > 0 && d.rangeStatePersistenceEnabled {
		if err := d.writeRangeCacheState(true); err != nil {
			for _, index := range changed {
				d.rangeStripes[index].state.Store(oldStates[index])
			}
			if _, statErr := os.Stat(d.rangeStatePath); statErr == nil {
				d.rangeStateStored.Store(true)
			}
			d.rangeStateMu.Unlock()
			return nil, err
		}
		d.rangeStateStored.Store(true)
		d.rangeNamespaceInitialized.Store(true)
	}
	for _, index := range stripes {
		d.rangeDeleteRefs[index]++
	}
	becameStored := !wasStored && d.rangeStateStored.Load()
	d.rangeStateMu.Unlock()
	if becameStored {
		d.evictForRangeState(ctx)
	}
	return &rangeCacheDelete{d: d, stripes: stripes}, nil
}

// finish retires the active generation in memory. The durable active marker
// intentionally remains until the next open, where recovery selects this same
// post-delete generation even if the process stopped during the delete.
func (d *rangeCacheDelete) finish() {
	if d == nil || d.d == nil || !d.finished.CompareAndSwap(false, true) {
		return
	}
	cache := d.d
	cache.rangeStateMu.Lock()
	defer cache.rangeStateMu.Unlock()
	for _, index := range d.stripes {
		if cache.rangeDeleteRefs[index] == 0 {
			continue
		}
		cache.rangeDeleteRefs[index]--
		if cache.rangeDeleteRefs[index] == 0 {
			state := cache.rangeStripes[index].state.Load()
			cache.rangeStripes[index].state.Store(((state >> 1) + 1) << 1)
		}
	}
}

func (d *DiskCache) rangeDir(path string) string {
	fence := d.rangeFence(path)
	return d.rangeDirAtEpoch(path, fence.epoch)
}

func (d *DiskCache) rangeDirAtEpoch(path string, epoch uint64) string {
	path = canonicalFilePath(path)
	sum := sha256.Sum256([]byte(path))
	namespace := hex.EncodeToString(d.rangeNamespace[:])
	return filepath.Join(d.path, diskCacheShard(path), fmt.Sprintf("%s%s-%016x-%s", rangeDirPrefix, namespace, epoch, hex.EncodeToString(sum[:])))
}

func rangeFilePath(dir string, entry IOEntry) string {
	if entry.Size < 0 {
		panic("should not cache size -1 entry")
	}
	return filepath.Join(dir, fmt.Sprintf("%d-%d%s", entry.Offset, entry.Size, cacheFileSuffix))
}
