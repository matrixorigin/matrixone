// Copyright 2022 Matrix Origin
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
	"flag"
	"io"
	"os"
	pathpkg "path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

var fixMissingFlag = flag.Bool(
	"fs-fix-missing",
	false,
	"indicates file services to try their best to fix missing files",
)

var fixMissingFromEnv = os.Getenv("MO_FS_FIX_MISSING") != ""

// legacyFilePrefix starts the name of a whole-object file cached by main.
const legacyFilePrefix = "full"

// legacyFiles holds, by object path, the whole-object files cached by main that the
// load kept.
type legacyFiles struct {
	mu   sync.Mutex
	keep bool
	m    map[string]*legacyObject
}

// legacyObject is the kept files of one object.
type legacyObject struct {
	paths []string
}

func (l *legacyFiles) add(object, diskPath string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m == nil {
		l.m = make(map[string]*legacyObject)
	}
	o := l.m[object]
	if o == nil {
		o = new(legacyObject)
		l.m[object] = o
	}
	o.paths = append(o.paths, diskPath)
}

// drop forgets the kept files of object and returns their paths.
func (l *legacyFiles) drop(object string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	o := l.m[object]
	if o == nil {
		return nil
	}
	delete(l.m, object)
	return o.paths
}

// objects returns the object paths with kept files, sorted.
func (l *legacyFiles) objects() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	ret := make([]string, 0, len(l.m))
	for object := range l.m {
		ret = append(ret, object)
	}
	sort.Strings(ret)
	return ret
}

// get returns the kept files of object.
func (l *legacyFiles) get(object string) (*legacyObject, []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	o := l.m[object]
	if o == nil {
		return nil, nil
	}
	return o, append([]string(nil), o.paths...)
}

// done forgets the kept files of object and returns their paths, if o is still its entry.
func (l *legacyFiles) done(object string, o *legacyObject) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m[object] != o {
		return nil
	}
	delete(l.m, object)
	return o.paths
}

// decodeLegacyFilePath returns the object path of the whole-object file cached by main at
// diskPath, sharded or not.
func decodeLegacyFilePath(root, diskPath string) (string, bool) {
	rel, err := filepath.Rel(root, diskPath)
	if err != nil {
		return "", false
	}
	if shard, rest, ok := strings.Cut(rel, string(filepath.Separator)); ok && isDiskCacheShard(shard) {
		rel = rest
	}
	rel, ok := strings.CutPrefix(rel, legacyFilePrefix)
	if !ok || !strings.HasSuffix(rel, cacheFileSuffix) {
		return "", false
	}
	rel = strings.TrimSuffix(rel, cacheFileSuffix)
	if rel == "" {
		return "", false
	}
	return fromOSPath(rel), true
}

// keepLegacyFile keeps the whole-object file cached by main at diskPath, found at startup,
// when the cache keeps them and its object was not deleted while the cache loads, and
// reports whether it did.
func (d *DiskCache) keepLegacyFile(diskPath string) bool {
	if !d.legacy.keep {
		return false
	}
	object, ok := decodeLegacyFilePath(d.path, diskPath)
	if !ok {
		return false
	}
	object = pathpkg.Clean(object)
	key := d.objectKey(object)
	stripe := d.loadDeletes.stripe(key)
	stripe.RLock()
	defer stripe.RUnlock()
	if d.loadDeletes.has(key) {
		return false
	}
	d.legacy.add(object, diskPath)
	return true
}

// restoreFromDiskCache writes to object storage the objects missing there of which the
// disk cache holds the whole: the files cached by main that the load kept, removed once
// their object is written or found, then the objects whose cached ranges cover them to
// the size the cache knows.
func (s *S3FS) restoreFromDiskCache(ctx context.Context) {
	if s.diskCache == nil {
		return
	}
	cache := s.diskCache
	select {
	case <-cache.load.done:
	case <-ctx.Done():
		return
	}
	logutil.Info("restore S3FS from disk cache",
		zap.Any("fs name", s.Name()),
		zap.Any("cache dir", cache.path),
	)
	for _, object := range cache.legacy.objects() {
		o, paths := cache.legacy.get(object)
		if o == nil {
			continue
		}
		err := s.restoreLegacyObject(ctx, object, paths)
		if err != nil {
			logutil.Info("restore from disk cache error",
				zap.Any("path", object),
				zap.Any("error", err),
			)
			continue
		}
		for _, p := range cache.legacy.done(object, o) {
			_ = os.Remove(p)
		}
	}
	for key, size := range cache.prefetched.snapshot() {
		object, ok := cache.objectOfKey(key)
		if !ok {
			continue
		}
		if err := s.restoreCachedObject(ctx, object, key, size); err != nil {
			logutil.Info("restore from disk cache error",
				zap.Any("path", object),
				zap.Any("error", err),
			)
		}
	}
}

// restoreLegacyObject writes object from the first of paths that opens, unless it exists.
func (s *S3FS) restoreLegacyObject(ctx context.Context, object string, paths []string) error {
	var err error
	for _, p := range paths {
		var f *os.File
		f, err = os.Open(p)
		if err != nil {
			continue
		}
		err = s.restoreObject(ctx, object, -1, f)
		_ = f.Close()
		return err
	}
	return err
}

// restoreCachedObject writes object, of size bytes, from the cached ranges of key that
// cover it, unless it exists or they do not cover it.
func (s *S3FS) restoreCachedObject(ctx context.Context, object, key string, size int64) error {
	cache := s.diskCache
	if size <= 0 {
		return nil
	}
	rs, ok := cache.ranges.covering(key, 0, size)
	if !ok {
		return nil
	}
	readers := make([]io.Reader, 0, len(rs))
	pos := int64(0)
	for _, r := range rs {
		if _, stale := cache.ranges.stale.Load(r.diskPath); stale || !cache.cache.Contains(r.diskPath) {
			return nil
		}
		f, err := os.Open(r.diskPath)
		if err != nil {
			return err
		}
		defer f.Close()
		end := min(r.offset+r.size, size)
		readers = append(readers, io.NewSectionReader(f, pos-r.offset, end-pos))
		pos = end
	}
	return s.restoreObject(ctx, object, size, io.MultiReader(readers...))
}

// restoreObject writes object from r, of size bytes or -1 when unknown; an object that
// exists is left as it is.
func (s *S3FS) restoreObject(ctx context.Context, object string, size int64, r io.Reader) error {
	err := s.Write(ctx, IOVector{
		FilePath: object,
		Entries: []IOEntry{
			{
				Size:           size,
				ReaderForWrite: r,
			},
		},
	})
	if moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
		return nil
	}
	if err == nil {
		logutil.Info("restore from disk cache",
			zap.Any("path", object),
		)
	}
	return err
}

// objectOfKey returns the object path of key, the key of an object of the cache.
func (d *DiskCache) objectOfKey(key string) (string, bool) {
	rel, err := filepath.Rel(d.path, key)
	if err != nil {
		return "", false
	}
	shard, name, ok := strings.Cut(rel, string(filepath.Separator))
	if !ok || !isDiskCacheShard(shard) {
		return "", false
	}
	name, ok = strings.CutSuffix(name, cacheFileSuffix)
	if !ok || name == "" {
		return "", false
	}
	return fromOSPath(name), true
}
