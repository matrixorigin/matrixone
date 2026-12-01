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
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

type rangeCacheStripe struct {
	mayHaveRanges atomic.Bool
	state         atomic.Uint64
	// Process-local identity of decodes and in-flight reads. Unlike the
	// disk epoch, it changes for each delete even when retirements overlap.
	readEpoch atomic.Uint64
}

// A stripe generation keeps deletion state bounded without retaining one
// permanent tombstone per object. It fences in-flight work, not the names
// of published ranges: only the deleted object's directory is retired.
type rangeCacheFence struct {
	stripe    *rangeCacheStripe
	epoch     uint64
	readEpoch uint64
	active    bool
	otherPath bool
}

func (d *DiskCache) rangeFence(path string) rangeCacheFence {
	path = canonicalFilePath(path)
	stripe := &d.rangeStripes[diskCacheShardNumber(path)]
	return stripe.fence()
}

func (stripe *rangeCacheStripe) fence() rangeCacheFence {
	state := stripe.state.Load()
	return rangeCacheFence{
		stripe:    stripe,
		epoch:     state >> 1,
		readEpoch: stripe.readEpoch.Load(),
		active:    state&1 != 0,
	}
}

func (f rangeCacheFence) current() bool {
	return !f.active && f.stripe != nil && f.stripe.state.Load() == f.epoch<<1
}

// Published disk entries and memory entries are invalidated by exact path.
// A delete on the same stripe does not invalidate a neighbor's cached bytes.
func (d *DiskCache) readFence(path string) rangeCacheFence {
	path = canonicalFilePath(path)
	stripe := &d.rangeStripes[diskCacheShardNumber(path)]
	return d.readFenceAtEpoch(path, stripe, stripe.readEpoch.Load())
}

func (d *DiskCache) readFenceAtEpoch(path string, stripe *rangeCacheStripe, entryEpoch uint64) rangeCacheFence {
	d.rangeRefsMu.RLock()
	defer d.rangeRefsMu.RUnlock()
	f := stripe.fence()
	if f.readEpoch != entryEpoch {
		// A delete crossed admission. Don't share this read with the new
		// generation or publish its bytes to either cache.
		return rangeCacheFence{stripe: stripe, active: true, readEpoch: entryEpoch}
	}
	if f.active {
		f.otherPath = d.deletingPaths[path] == 0
	}
	return f
}

func (f rangeCacheFence) memoryCurrent() bool {
	if f.active {
		return f.otherPath && f.stripe.readEpoch.Load() == f.readEpoch
	}
	return f.current()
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
	if !d.rangeStatePersistenceEnabled {
		// A smaller cache cannot afford the old namespace. Make its removal
		// durable before admitting deletes in process-local mode. Sync even
		// on ENOENT: a previous startup may have unlinked it but failed Sync.
		if err := os.Remove(d.rangeStatePath); err != nil && !os.IsNotExist(err) {
			return err
		}
		if err := syncRangeDir(d.path); err != nil {
			return err
		}
		if _, err := io.ReadFull(rand.Reader, d.rangeNamespace[:]); err != nil {
			return err
		}
		d.rangeNamespaceInitialized.Store(true)
		return nil
	}
	data, err := os.ReadFile(d.rangeStatePath)
	switch {
	case err == nil && validRangeCacheState(data):
		d.rangeStateStored.Store(true)
		copy(d.rangeNamespace[:], data[len(rangeCacheStateMagic):rangeCacheStateHeaderBytes])
		for i := range d.rangeStripes {
			d.rangeStripes[i].mayHaveRanges.Store(true)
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
		// A temporarily unreadable state could become readable on reopen.
		// Treat it like persisted state until we can durably replace it.
		d.rangeStateStored.Store(true)
		logutil.Warn("read disk-cache range state; starting a cold range namespace", zap.Error(err))
	}
	if _, err := io.ReadFull(rand.Reader, d.rangeNamespace[:]); err != nil {
		return err
	}
	for i := range d.rangeStripes {
		d.rangeStripes[i].state.Store(0)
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
	if err := d.rangeStateIO.Acquire(ctx, 1); err != nil {
		return err
	}
	var newlyStored bool
	defer func() {
		d.rangeStateIO.Release(1)
		if newlyStored {
			d.evictForRangeState(ctx)
		}
	}()
	if d.rangeNamespaceInitialized.Load() {
		return nil
	}
	if !d.rangeStatePersistenceEnabled {
		d.rangeNamespaceInitialized.Store(true)
		return nil
	}
	if err := d.writeRangeCacheState(false); err != nil {
		// The fresh namespace remains usable in this process only.
		d.rangeNamespaceInitialized.Store(true)
		logutil.Warn("persist disk-cache range namespace; ranges will be process-local", zap.Error(err))
		return nil
	}
	d.rangeStateStored.Store(true)
	d.rangeNamespaceInitialized.Store(true)
	newlyStored = true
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
	return syncRangeDir(d.path)
}

func syncRangeDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

type rangeCacheDelete struct {
	d        *DiskCache
	stripes  []uint32
	paths    []string
	finished atomic.Bool
}

// beginRangeDelete fences cached ranges before backing deletion. It replaces
// a previously persisted state file at most once per batch, without waiting
// for in-flight data copies, decodes or file syncs.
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

	if err := d.rangeStateIO.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer d.rangeStateIO.Release(1)
	d.rangeRefsMu.Lock()
	oldStates := make(map[uint32]uint64, len(stripes))
	for _, index := range stripes {
		if d.rangeDeleteRefs[index] != 0 {
			continue
		}
		state := d.rangeStripes[index].state.Load()
		epoch := state >> 1
		if epoch >= (^uint64(0)>>1)-1 {
			d.rangeRefsMu.Unlock()
			return nil, moerr.NewInternalError(ctx, "disk-cache range generation exhausted")
		}
		oldStates[index] = state
	}
	for index, state := range oldStates {
		d.rangeStripes[index].state.Store((state + 2) | 1)
	}
	for _, index := range stripes {
		d.rangeDeleteRefs[index]++
		d.rangeStripes[index].readEpoch.Add(1)
	}
	if d.deletingPaths == nil {
		d.deletingPaths = make(map[string]int, len(canonical))
	}
	for _, path := range canonical {
		d.deletingPaths[path]++
	}
	d.rangeRefsMu.Unlock()
	retired := &rangeCacheDelete{d: d, stripes: stripes, paths: canonical}
	// Until the first namespace is persisted, no earlier range can be
	// reopened. An in-memory fence still invalidates in-flight publishers;
	// a concurrent first fill snapshots these stripes under the same I/O gate.
	if err := d.retireRangeDirs(ctx, canonical); err != nil {
		retired.release(oldStates)
		return nil, err
	}
	if d.rangeStateStored.Load() {
		if err := d.writeRangeCacheState(true); err != nil {
			retired.release(oldStates)
			return nil, err
		}
		d.rangeNamespaceInitialized.Store(true)
	}
	return retired, nil
}

// finish retires the active generation in memory. The durable active marker
// intentionally remains until the next open, where recovery selects this same
// post-delete generation even if the process stopped during the delete.
func (retired *rangeCacheDelete) finish() {
	if retired == nil || retired.d == nil || !retired.finished.CompareAndSwap(false, true) {
		return
	}
	retired.release(nil)
}

func (retired *rangeCacheDelete) release(rollback map[uint32]uint64) {
	d := retired.d
	d.rangeRefsMu.Lock()
	defer d.rangeRefsMu.Unlock()
	for _, path := range retired.paths {
		d.deletingPaths[path]--
		if d.deletingPaths[path] == 0 {
			delete(d.deletingPaths, path)
		}
	}
	if len(d.deletingPaths) == 0 {
		d.deletingPaths = nil
	}
	for _, index := range retired.stripes {
		d.rangeDeleteRefs[index]--
		if d.rangeDeleteRefs[index] == 0 {
			// Roll back only a stripe first retired by a failed admission.
			// A prior successful owner may have finished during this write.
			if old, ok := rollback[index]; ok {
				d.rangeStripes[index].state.Store(old)
			} else {
				state := d.rangeStripes[index].state.Load()
				d.rangeStripes[index].state.Store(((state >> 1) + 1) << 1)
			}
		}
		// Readers sample this before taking rangeRefsMu. Advance it only
		// after removing the path and transitioning the stripe, even if
		// another delete still owns the stripe.
		d.rangeStripes[index].readEpoch.Add(1)
	}
}

func (d *DiskCache) rangeDir(path string) string {
	path = canonicalFilePath(path)
	sum := sha256.Sum256([]byte(path))
	namespace := hex.EncodeToString(d.rangeNamespace[:])
	return filepath.Join(d.path, diskCacheShard(path), rangeDirPrefix+namespace+"-obj-"+hex.EncodeToString(sum[:]))
}

// The stripe fences are already active. Drain renames that claimed before
// retirement, detach just the selected object directories and make the
// unlinks durable before allowing the backing delete. Even ENOENT needs a
// shard barrier: an earlier eviction or failed delete need not have synced it.
func (d *DiskCache) retireRangeDirs(ctx context.Context, paths []string) error {
	shards := make(map[string]struct{})
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		stripe := &d.rangeStripes[diskCacheShardNumber(path)]
		if !stripe.mayHaveRanges.Load() {
			continue
		}
		dir := d.rangeDir(path)
		shard := filepath.Dir(dir)
		shards[shard] = struct{}{}
		// Excludes both final range publication and MkdirAll/CreateTemp.
		// Cancellation while waiting releases the enclosing state I/O slot.
		if err := d.directoryGate.Acquire(ctx, directoryExclusive); err != nil {
			return err
		}
		trash, err := trashCacheDir(dir)
		d.directoryGate.Release(directoryExclusive)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err := d.forgetRetiredRanges(ctx, dir, trash); err != nil {
			return err
		}
		if err := os.RemoveAll(trash); err != nil {
			return err
		}
	}
	if d.rangeStateStored.Load() {
		for shard := range shards {
			err := syncRangeDir(shard)
			if os.IsNotExist(err) {
				continue // writeRangeCacheState syncs the cache root below
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *DiskCache) forgetRetiredRanges(ctx context.Context, dir, trash string) (err error) {
	f, err := os.Open(trash)
	if os.IsNotExist(err) { // the cache loader may already have removed an empty directory
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	for {
		names, err := f.Readdirnames(128)
		for _, name := range names {
			if strings.HasSuffix(name, cacheFileSuffix) {
				d.cache.Delete(ctx, filepath.Join(dir, name))
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func rangeFilePath(dir string, entry IOEntry) string {
	if entry.Size < 0 {
		panic("should not cache size -1 entry")
	}
	return filepath.Join(dir, fmt.Sprintf("%d-%d%s", entry.Offset, entry.Size, cacheFileSuffix))
}
