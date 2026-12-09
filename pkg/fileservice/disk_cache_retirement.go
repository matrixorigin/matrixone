// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const cacheRetirementDir = ".retired-objects"

// diskRetirements owns durable object invalidation intents. Cache bytes are
// optional, but an authoritative mutation must not proceed unless the cache
// can prove those bytes will stay unreadable after reopening its directory.
// The count makes the usual (no pending retirements) read path lock-free.
type diskRetirements struct {
	root, dir string
	mu        sync.Mutex
	entries   map[string]*diskRetirement
	// visible is the read-side view; disk I/O under mu never blocks reads.
	visible sync.Map
	count   atomic.Int64
	users   int
	// A historical peer can have left unindexed files. Keep the need for
	// physical namespace proof separate from current ownership.
	shared          bool
	membershipEpoch uint64
}

type diskRetirement struct {
	active atomic.Int32
	// Protected by diskRetirements.mu. A proof begun before a later
	// mutation cannot authorize forgetting that mutation's intent.
	generation uint64
	needsProof bool
	ownerEpoch uint64
	// Memory invalidation for a historical shared intent must happen
	// outside the publisher (cache callbacks may re-enter FileService).
	recoveryEpoch      uint64
	recoveryGeneration uint64
}

func retirementName(key string) string {
	// Normal object paths fit in a directory entry. They need only the
	// batch directory sync, not one data-file fsync per deleted object.
	if base64.RawURLEncoding.EncodedLen(len(key))+2 <= 240 {
		return "k-" + base64.RawURLEncoding.EncodeToString([]byte(key))
	}
	digest := sha256.Sum256([]byte(key))
	return "h-" + hex.EncodeToString(digest[:])
}

func openDiskRetirements(root string) (*diskRetirements, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	r := &diskRetirements{root: root, dir: filepath.Join(root, cacheRetirementDir), entries: make(map[string]*diskRetirement), users: 1}
	if err := os.MkdirAll(r.dir, 0755); err != nil {
		return nil, err
	}
	// Persist the metadata directory itself before any mutation can rely on it.
	if err := syncLocalDir(root); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(r.dir)
	if err != nil {
		return nil, err
	}
	for _, file := range files {
		if strings.HasPrefix(file.Name(), ".tmp.") {
			// An unfinished publication never authorized a mutation. A
			// different live cache instance may still own this temp file.
			continue
		}
		var key []byte
		if strings.HasPrefix(file.Name(), "k-") {
			key, err = base64.RawURLEncoding.DecodeString(file.Name()[2:])
		} else {
			key, err = os.ReadFile(filepath.Join(r.dir, file.Name()))
		}
		if err != nil {
			return nil, err
		}
		rel := string(key)
		if file.Name() != retirementName(rel) || !validRetirementKey(rel) {
			return nil, moerr.NewInternalErrorNoCtx("invalid disk cache retirement marker")
		}
		r.entries[rel] = &diskRetirement{needsProof: true}
		r.visible.Store(rel, r.entries[rel])
	}
	r.count.Store(int64(len(r.entries)))
	return r, nil
}

func validRetirementKey(rel string) bool {
	return rel != "." && rel != ".." && !filepath.IsAbs(rel) &&
		!strings.HasPrefix(rel, ".."+string(filepath.Separator)) &&
		filepath.Clean(rel) == rel
}

func (r *diskRetirements) relative(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(r.root, absolute)
	if err != nil {
		return "", err
	}
	if !validRetirementKey(rel) {
		return "", moerr.NewInvalidInputNoCtx("disk cache retirement path outside cache")
	}
	return rel, nil
}

func (r *diskRetirements) hasAny() bool { return r != nil && r.count.Load() != 0 }

func (r *diskRetirements) active(path string) bool {
	if !r.hasAny() {
		return false
	}
	key, err := r.relative(path)
	if err != nil {
		return true
	}
	v, ok := r.visible.Load(key)
	return ok && v.(*diskRetirement).active.Load() > 0
}

func (r *diskRetirements) has(path string) bool {
	if r == nil || r.count.Load() == 0 {
		return false
	}
	key, err := r.relative(path)
	if err != nil {
		return true
	}
	_, ok := r.visible.Load(key)
	return ok
}

// publish writes the intent through a closed, synced temporary file, then
// atomically installs it. The batch syncs the marker directory before the
// authoritative operation starts.
func (r *diskRetirements) publish(key string) (err error) {
	name := retirementName(key)
	if strings.HasPrefix(name, "k-") {
		f, err := os.OpenFile(filepath.Join(r.dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if os.IsExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return f.Close()
	}
	f, err := os.CreateTemp(r.dir, ".tmp.*")
	if err != nil {
		return err
	}
	defer func() { _ = f.Close(); _ = os.Remove(f.Name()) }()
	if _, err = f.WriteString(key); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(r.dir, retirementName(key)))
}

// begin prepares all intents before storage mutation and returns the
// reservation's release. The caller releases only after retiring live cache
// generations. Publisher jobs can coalesce; their cleanup proof is independent
// of the mutation reservation.
func (r *diskRetirements) begin(paths []string, needsProof bool) (func(), error) {
	if len(paths) == 0 {
		return func() {}, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, 0, len(paths))
	for _, path := range paths {
		key, err := r.relative(path)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	for _, key := range keys {
		if r.entries[key] == nil {
			if err := r.publish(key); err != nil {
				return nil, err
			}
			r.entries[key] = &diskRetirement{ownerEpoch: r.membershipEpoch}
			r.visible.Store(key, r.entries[key])
			r.count.Add(1)
		}
	}
	// Even a pre-existing marker can be from an earlier failed sync.
	if err := syncLocalDir(r.dir); err != nil {
		return nil, err
	}
	for _, key := range keys {
		entry := r.entries[key]
		entry.generation++
		entry.needsProof = entry.needsProof || needsProof
		entry.active.Add(1)
	}
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, key := range keys {
			entry := r.entries[key]
			entry.active.Add(-1)
		}
	}), nil
}

// cleaned records a completed physical removal. Do not drop an intent while
// another storage mutation still owns it, or while another cache instance
// shares the directory and may know more ranges for the object.
func (r *diskRetirements) cleaned(path string, verified func(needsProof, discardLive bool) (bool, error)) error {
	if r == nil || r.count.Load() == 0 {
		return nil
	}
	key, err := r.relative(path)
	if err != nil {
		return err
	}
	r.mu.Lock()
	entry := r.entries[key]
	if entry == nil || r.users != 1 || entry.active.Load() != 0 {
		r.mu.Unlock()
		return nil
	}
	generation, epoch := entry.generation, r.membershipEpoch
	discardLive := entry.ownerEpoch != epoch
	if discardLive && (entry.recoveryEpoch != epoch || entry.recoveryGeneration != generation) {
		r.mu.Unlock()
		return nil
	}
	needsProof := entry.needsProof || r.shared
	r.mu.Unlock()

	// Filesystem verification belongs to the object's publisher, not the
	// global intent lock. Revalidate the mutation generation afterward.
	ok, err := verified(needsProof, discardLive)
	if err != nil || !ok {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries[key] != entry || r.users != 1 || r.membershipEpoch != epoch ||
		entry.active.Load() != 0 || entry.generation != generation {
		return nil
	}
	return r.forgetLocked(key)
}

// prepareSharedRecovery invalidates the surviving owner's memory generation
// before allowing its publisher to discard the possibly stale shared index.
// No callback runs under the marker mutex or on the object publisher.
func (d *DiskCache) prepareSharedRecovery(ctx context.Context, path string) error {
	r := d.retirements
	key, err := r.relative(path)
	if err != nil {
		return err
	}
	r.mu.Lock()
	entry := r.entries[key]
	if entry == nil || r.users != 1 || entry.active.Load() != 0 || entry.ownerEpoch == r.membershipEpoch {
		r.mu.Unlock()
		return nil
	}
	generation, epoch := entry.generation, r.membershipEpoch
	if entry.recoveryEpoch == epoch && entry.recoveryGeneration == generation {
		r.mu.Unlock()
		return nil
	}
	r.mu.Unlock()

	// The range cache shares its allocator with its FileService memory
	// cache. Peers may have cached the old decoded data independently.
	if memory, ok := d.cacheDataAllocator.(*MemCache); ok && strings.HasSuffix(key, cacheFileSuffix) {
		_, object, ok := strings.Cut(key, string(filepath.Separator))
		if !ok {
			return moerr.NewInternalErrorNoCtx("invalid shared retirement key")
		}
		file := fromOSPath(strings.TrimSuffix(object, cacheFileSuffix))
		if err := memory.DeletePaths(ctx, []string{file}); err != nil {
			return err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries[key] == entry && r.users == 1 && r.membershipEpoch == epoch &&
		entry.generation == generation && entry.active.Load() == 0 {
		entry.recoveryEpoch, entry.recoveryGeneration = epoch, generation
	}
	return nil
}

func (r *diskRetirements) forgetLocked(key string) error {
	if err := os.Remove(filepath.Join(r.dir, retirementName(key))); err != nil && !os.IsNotExist(err) {
		return err
	}
	// Data removal was synced first. If a crash resurrects this marker,
	// startup conservatively misses the object again; no stale data can return.
	delete(r.entries, key)
	r.visible.Delete(key)
	r.count.Add(-1)
	return nil
}

func (d *DiskCache) retirementKeys() []string {
	r := d.retirements
	if r == nil || r.count.Load() == 0 {
		return nil
	}
	var paths []string
	r.visible.Range(func(key, _ any) bool {
		paths = append(paths, filepath.Join(d.path, key.(string)))
		return true
	})
	return paths
}

func (d *DiskCache) prepareRetirement(paths []string) (func(), error) {
	if d == nil {
		return func() {}, nil
	}
	keys := make([]string, 0, len(paths))
	for _, path := range paths {
		keys = append(keys, d.objectKey(path))
	}
	return d.beginRetirements(keys)
}

// Sync the directory that owned the removed name. If it disappeared,
// establish durability through the surviving ancestors as well.
func (d *DiskCache) syncRemovedCacheParent(path string) error {
	err := d.retirementSyncDir(filepath.Dir(path))
	if os.IsNotExist(err) {
		return d.syncRetirementAncestors(path)
	}
	return err
}

// syncRetirementAncestors establishes durable absence even when a previously
// removed parent is missing. Sync every surviving ancestor up to the cache
// root, not just the nearest one: otherwise that parent's own disappearance
// may not survive a crash.
func (d *DiskCache) syncRetirementAncestors(path string) error {
	root := filepath.Clean(d.path)
	for dir := filepath.Dir(path); ; dir = filepath.Dir(dir) {
		err := d.retirementSyncDir(dir)
		if err != nil && (!os.IsNotExist(err) || dir == root) {
			return err
		}
		if dir == root {
			return nil
		}
		if filepath.Dir(dir) == dir {
			return moerr.NewInternalErrorNoCtx("retirement path outside cache root")
		}
	}
}

// proveRangeRetirement handles old extents not reflected in the in-memory
// index (reopened intents or an incomplete initial load). V2 puts the range
// prefix on the first component of the object path. Enumerate only that
// object's shard; for a nested object, probe the exact suffix of each matching
// prefix directory, not the whole subtree. The caller owns the object
// publisher and the loader has stopped.
func (d *DiskCache) proveRangeRetirement(key string) error {
	rel, err := filepath.Rel(d.path, key)
	if err != nil {
		return err
	}
	sep := string(filepath.Separator)
	shard, object, ok := strings.Cut(rel, sep)
	if !ok || !isDiskCacheShard(shard) || !strings.HasSuffix(object, cacheFileSuffix) {
		return moerr.NewInternalErrorNoCtx("invalid range retirement key")
	}
	first, tail, _ := strings.Cut(object, sep)
	dir := filepath.Join(d.path, shard)
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	ranges := d.ranges.of(key)
	liveRanges := make(map[string]struct{}, len(ranges))
	for _, extent := range ranges {
		liveRanges[extent.diskPath] = struct{}{}
	}
	for _, entry := range entries {
		prefix, name, ok := strings.Cut(entry.Name(), rangeFileSeparator)
		if !ok || name != first {
			continue
		}
		offset, size, ok := strings.Cut(strings.TrimPrefix(prefix, rangeFilePrefix), "-")
		if !ok || !strings.HasPrefix(prefix, rangeFilePrefix) {
			continue
		}
		if _, ok := parseCanonicalHex(offset); !ok {
			continue
		}
		if _, ok := parseCanonicalHex(size); !ok {
			continue
		}
		if tail != "" && !entry.IsDir() {
			continue
		}
		path := filepath.Join(dir, entry.Name(), tail)
		// Known live ranges were published after retirement. Do not
		// discard them just because older extents needed recovery.
		if _, live := liveRanges[path]; !live {
			if err := d.removeRange(path, key); err != nil {
				return err
			}
		}
		if err := d.syncRetirementAncestors(path); err != nil {
			return err
		}
	}
	// Even an empty or missing shard needs a durability proof. Its
	// namespace may have changed before a previous fsync failed.
	return d.syncRetirementAncestors(filepath.Join(dir, first))
}

// finishRetirement is called by the object's publisher. A complete initial
// load and known removals suffice for ordinary retirements begun after loading. Otherwise obtain
// a fresh, per-object filesystem proof, without reindexing the cache or
// depending on an unrelated directory becoming readable.
func (d *DiskCache) finishRetirement(key string) error {
	if !d.retirements.hasAny() || d.loadDeletes.isLoading() || d.dirEntries && strings.HasSuffix(key, cacheDirSuffix) {
		return nil
	}
	return d.retirements.cleaned(key, func(needsProof, discardLive bool) (bool, error) {
		if discardLive {
			// A survivor's live index can still describe a peer's deleted
			// object. Do not use it as positive evidence of a fresh range.
			d.pub.trip(key)
			d.stopFills(key)
			d.prefetched.forget(key)
			d.ranges.retireAll(key)
			for _, path := range d.ranges.staleOf(key) {
				if err := d.removeRange(path, key); err != nil {
					return false, err
				}
			}
		}
		if len(d.ranges.staleOf(key)) != 0 || d.hasPendingEviction(key) {
			return false, nil
		}
		if needsProof || !d.loadComplete.Load() {
			if err := d.proveRangeRetirement(key); err != nil {
				return false, err
			}
		}
		return len(d.ranges.staleOf(key)) == 0 && !d.cache.Contains(key) && !d.hasPendingEviction(key), nil
	})
}

const (
	retirementRetryInterval = 30 * time.Second
	retirementRetryBatch    = 64
)

func (d *DiskCache) retryRetirement(key string) error {
	if !d.retirements.has(key) || d.retirements.active(key) {
		return nil
	}
	if d.dirEntries && strings.HasSuffix(key, cacheDirSuffix) {
		return d.removeEntry(key)
	}
	// Remove known failed extents first, then prove any unindexed ones.
	return d.removeStale([]string{key})
}

func (d *DiskCache) recoverRetirements() {
	for i, key := range d.retirementKeys() {
		if i == retirementRetryBatch {
			break
		}
		d.pub.queue(key, queuedJob{"retirement", key}, func() error {
			return d.retryRetirement(key)
		})
	}
}

// retryRetirements runs one bounded batch per interval, with at most one
// outstanding retry publication. Snapshot iteration gives every pending key
// a chance even when a particular directory remains inaccessible. The
// publisher's lifetime cancels the worker; Close joins it.
func (d *DiskCache) retryRetirements(ctx context.Context, interval time.Duration) {
	defer close(d.retirementRetryDone)
	select {
	case <-d.load.done:
	case <-ctx.Done():
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var keys []string
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		d.retirements.mu.Lock()
		shared := d.retirements.users != 1
		d.retirements.mu.Unlock()
		if shared || !d.retirements.hasAny() {
			keys = nil
			continue
		}
		if len(keys) == 0 {
			keys = d.retirementKeys()
		}
		for i := 0; i < retirementRetryBatch && len(keys) > 0; i++ {
			key := keys[0]
			keys[0] = ""
			keys = keys[1:]
			if !d.retirements.has(key) || d.retirements.active(key) {
				continue
			}
			if err := d.prepareSharedRecovery(ctx, key); err != nil {
				continue
			}
			done := make(chan struct{})
			if !d.pub.queue(key, queuedJob{"retry-retirement", key}, func() error {
				defer close(done)
				return d.retryRetirement(key)
			}) {
				return
			}
			select {
			case <-done:
			case <-ctx.Done():
				return
			}
		}
	}
}

// Index entries have one exact physical directory. After beginDelete fences
// new publications, absence of that directory and of any pre-delete
// publication proves that there is no old entry to retire. A range cache has
// many physical extent names, so it records every requested object.
func (d *DiskCache) needsRetirement(key string) bool {
	if !d.dirEntries || d.retirements.has(key) {
		return true
	}
	d.retirements.mu.Lock()
	shared := d.retirements.shared
	d.retirements.mu.Unlock()
	if shared {
		return true
	}
	d.pub.mu.Lock()
	pending := len(d.pub.mu.fences[key]) != 0
	d.pub.mu.Unlock()
	if pending {
		return true
	}
	_, err := os.Lstat(key)
	return !os.IsNotExist(err)
}

func (d *DiskCache) prepareFencedRetirement(keys []string) (func(), error) {
	if d == nil {
		return func() {}, nil
	}
	pending := make([]string, 0, len(keys))
	for _, key := range keys {
		if d.needsRetirement(key) {
			pending = append(pending, key)
		}
	}
	return d.beginRetirements(pending)
}

type pendingDiskEviction struct{ object string }

func (d *DiskCache) hasPendingEviction(key string) bool {
	found := false
	d.pendingEvictions.Range(func(_, value any) bool {
		found = value.(*pendingDiskEviction).object == key
		return !found
	})
	return found
}

// A whole index entry replacement atomically changes its sole physical
// directory. Its synced new directory is a stronger proof than a partial
// range sweep, including when another cache shares the directory.
func (r *diskRetirements) replaced(path string, fc *fence) error {
	if !r.has(path) {
		return nil
	}
	key, err := r.relative(path)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.entries[key]
	if entry == nil || entry.active.Load() != 0 || fc == nil || fc.isTripped() {
		return nil
	}
	return r.forgetLocked(key)
}

func (d *DiskCache) beginRetirements(keys []string) (func(), error) {
	release, err := d.retirements.begin(keys, d.loadDeletes.isLoading())
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return release, nil
	}
	diskCacheDirs.mu.Lock()
	peers := append([]*DiskCache(nil), diskCacheDirs.m[d.dirKey]...)
	diskCacheDirs.mu.Unlock()
	for _, key := range keys {
		rel, err := d.retirements.relative(key)
		if err != nil {
			release()
			return nil, err
		}
		for _, peer := range peers {
			peer.pub.trip(filepath.Join(peer.path, rel))
		}
	}
	return release, nil
}
