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
	// removing holds, by object path, the kept files of deleted objects not yet removed.
	removing map[string][]string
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

// drop forgets the kept files of object and holds their paths for takeRemoving.
func (l *legacyFiles) drop(object string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	o := l.m[object]
	if o == nil {
		return
	}
	delete(l.m, object)
	if l.removing == nil {
		l.removing = make(map[string][]string)
	}
	l.removing[object] = append(l.removing[object], o.paths...)
}

// takeRemoving returns the paths drop holds for object and forgets them.
func (l *legacyFiles) takeRemoving(object string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	paths := l.removing[object]
	delete(l.removing, object)
	return paths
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
	if !ok || !strings.HasSuffix(rel, legacyCacheFileSuffix) {
		return "", false
	}
	rel = strings.TrimSuffix(rel, legacyCacheFileSuffix)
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

// restoreRun is the restore of a file service from its disk cache, started by
// startRestore.
type restoreRun struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// running is set while the restore runs.
	running bool
	// writes holds the writes of the restore in progress, by object path.
	writes map[string]*restoreWrite
	// deleted holds the objects deleted while the restore runs.
	deleted map[string]struct{}
}

// restoreWrite is a write of the restore in progress.
type restoreWrite struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// startRestore runs restoreFromDiskCache in the background until it ends or the file
// service closes.
func (s *S3FS) startRestore() {
	ctx, cancel := context.WithCancel(context.Background())
	r := &s.restore
	r.cancel = cancel
	r.done = make(chan struct{})
	r.mu.Lock()
	r.running = true
	r.mu.Unlock()
	go func() {
		defer close(r.done)
		defer cancel()
		s.restoreFromDiskCache(ctx)
	}()
}

// stopRestore stops the restore and waits until it ends or ctx ends.
func (s *S3FS) stopRestore(ctx context.Context) {
	r := &s.restore
	if r.done == nil {
		return
	}
	r.cancel()
	select {
	case <-r.done:
	case <-ctx.Done():
	}
}

// begin starts the write of object by the restore and returns its context, unless object
// was deleted while the restore runs.
func (r *restoreRun) begin(ctx context.Context, object string) (context.Context, *restoreWrite, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.deleted[object]; ok {
		return nil, nil, false
	}
	ctx, cancel := context.WithCancel(ctx)
	w := &restoreWrite{cancel: cancel, done: make(chan struct{})}
	if r.writes == nil {
		r.writes = make(map[string]*restoreWrite)
	}
	r.writes[object] = w
	return ctx, w, true
}

// end ends the write w of object.
func (r *restoreRun) end(object string, w *restoreWrite) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writes[object] == w {
		delete(r.writes, object)
	}
	w.cancel()
	close(w.done)
}

// finish notes the end of the restore.
func (r *restoreRun) finish() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.running = false
	r.deleted = nil
}

// deleting keeps the restore from writing object from now on, stops its write of object
// in progress and waits until it ends or ctx ends.
func (r *restoreRun) deleting(ctx context.Context, object string) error {
	r.mu.Lock()
	if !r.running {
		r.mu.Unlock()
		return nil
	}
	if r.deleted == nil {
		r.deleted = make(map[string]struct{})
	}
	r.deleted[object] = struct{}{}
	w := r.writes[object]
	r.mu.Unlock()
	if w == nil {
		return nil
	}
	w.cancel()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// restoreFromDiskCache writes to object storage the objects missing there of which the
// disk cache holds the whole: the files cached by main that the load kept, removed once
// their object is written or found, then the objects whose cached ranges cover them to
// the size the cache knows. It ends when ctx ends.
func (s *S3FS) restoreFromDiskCache(ctx context.Context) {
	defer s.restore.finish()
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
		if ctx.Err() != nil {
			return
		}
		o, paths := cache.legacy.get(object)
		if o == nil {
			continue
		}
		err := s.restoreWrite(ctx, object, func(ctx context.Context) error {
			return s.restoreLegacyObject(ctx, object, paths)
		})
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
		if ctx.Err() != nil {
			return
		}
		object, ok := cache.objectOfKey(key)
		if !ok {
			continue
		}
		err := s.restoreWrite(ctx, object, func(ctx context.Context) error {
			return s.restoreCachedObject(ctx, object, key, size)
		})
		if err != nil {
			logutil.Info("restore from disk cache error",
				zap.Any("path", object),
				zap.Any("error", err),
			)
		}
	}
}

// restoreWrite runs write, the write of object by the restore, unless object was deleted
// while the restore runs, in which case it returns ErrFileNotFound.
func (s *S3FS) restoreWrite(ctx context.Context, object string, write func(context.Context) error) error {
	ctx, w, ok := s.restore.begin(ctx, object)
	if !ok {
		return moerr.NewFileNotFoundNoCtx(object)
	}
	defer s.restore.end(object, w)
	return write(ctx)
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
