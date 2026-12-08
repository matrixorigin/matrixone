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
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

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
	shared  bool
}

type diskRetirement struct {
	active atomic.Int32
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
		r.entries[rel] = &diskRetirement{}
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
func (r *diskRetirements) begin(paths []string) (func(), error) {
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
			r.entries[key] = &diskRetirement{}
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
func (r *diskRetirements) cleaned(path string, verified func() bool) error {
	if r == nil || r.count.Load() == 0 {
		return nil
	}
	key, err := r.relative(path)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.entries[key]
	if entry == nil || r.users != 1 || r.shared || entry.active.Load() != 0 || !verified() {
		return nil
	}
	return r.forgetLocked(key)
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

// syncRemovedCacheParents confirms that the removal cannot reappear on a
// later mount. If an entire parent disappeared, sync its nearest ancestor.
func syncRemovedCacheParents(paths []string) error {
	dirs := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		dirs[filepath.Dir(path)] = struct{}{}
	}
	var err error
	for dir := range dirs {
		for {
			e := syncLocalDir(dir)
			if os.IsNotExist(e) && filepath.Dir(dir) != dir {
				dir = filepath.Dir(dir)
				continue
			}
			err = errors.Join(err, e)
			break
		}
	}
	return err
}

// finishRetirement is called only after removal by the object's publisher. A
// successful complete startup scan is also required, since files not yet
// indexed (or inaccessible to the loader) may still contain old data.
func (d *DiskCache) finishRetirement(key string) error {
	return d.retirements.cleaned(key, func() bool {
		// Live ranges may already belong to the rewritten object. Old
		// ranges are retired before the mutation reservation ends, while
		// startup indexing is blocked by the intent.
		return d.loadComplete.Load() && len(d.ranges.staleOf(key)) == 0 &&
			!d.cache.Contains(key) && !d.hasPendingEviction(key)
	})
}

func (d *DiskCache) recoverRetirements() {
	for _, key := range d.retirementKeys() {
		d.pub.queue(key, queuedJob{"retirement", key}, func() error {
			if d.dirEntries && strings.HasSuffix(key, cacheDirSuffix) {
				return d.removeEntry(key)
			}
			return d.removeRanges(key)
		})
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
	release, err := d.retirements.begin(keys)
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
