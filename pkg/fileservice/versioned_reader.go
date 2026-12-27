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
	"crypto/sha256"
	"fmt"
	"io"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// OpenCachedReaderAt checks the current object once per file open. Each
// miss must still read that version, even if a peer has replaced the key.
// A nil reader means the caller should use its ordinary Read path.
func (s *S3FS) OpenCachedReaderAt(ctx context.Context, file string, size int64) (io.ReaderAt, error) {
	if s.diskCache == nil {
		return nil, nil
	}
	if _, ok := s.rawStorage.(objectStorageIdentityReader); !ok {
		return nil, nil
	}
	path, err := parseFilePathAtService(file, s.name)
	if err != nil {
		return nil, err
	}
	defer recordReadTime(ctx, time.Now())
	reader, err := s.versionedReader(ctx, path)
	if err != nil || reader == nil {
		return nil, err
	}
	if reader.id.Size != size {
		return nil, ErrObjectChanged
	}
	return reader, nil
}

func (s *S3FS) versionedReader(ctx context.Context, path Path) (*versionedReaderAt, error) {
	key := s.pathToKey(path.File)
	res, err := s.server.Do(ctx, statIdentityRequest{key: key})
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrInvalidInput) || moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
			return nil, nil
		}
		return nil, err
	}
	id := res.identity
	readID, err := s.currentReadIdentity(id)
	if err != nil {
		return nil, nil
	}
	// '+' is rejected by ParsePath. The private name can never overlap a
	// user path or a legacy unversioned range, and never reaches storage.
	digest := sha256.Sum256([]byte(fmt.Sprintf("%q %q %q %q %d", s.objectNamespace, key, id.VersionID, id.ETag, id.Size)))
	return &versionedReaderAt{ctx: ctx, fs: s, key: key, id: readID, cachePath: Path{File: fmt.Sprintf("+%x", digest)}}, nil
}

type versionedReaderAt struct {
	ctx       context.Context
	fs        *S3FS
	key       string
	id        ObjectIdentity
	cachePath Path
}

func (r *versionedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 || off >= r.id.Size {
		return 0, io.EOF
	}
	size := min(int64(len(p)), r.id.Size-off)
	defer recordReadTime(r.ctx, time.Now())
	if _, err := r.read(p[:size], off, SkipFullFilePreloads); err != nil {
		return 0, err
	}
	if size < int64(len(p)) {
		return int(size), io.EOF
	}
	return int(size), nil
}

func (i *IOVector) cachePath() (Path, error) {
	if i.versionedPath != nil {
		return *i.versionedPath, nil
	}
	return i.parsedFilePath()
}

// parsedFilePath is ParsePath(FilePath), taken from the file service's Read
// of this vector when it has parsed the same string.
func (i *IOVector) parsedFilePath() (Path, error) {
	if i.parsedFor != "" && i.parsedFor == i.FilePath {
		return i.parsed, nil
	}
	return ParsePath(i.FilePath)
}

func (r *versionedReaderAt) read(buf []byte, off int64, policy Policy) (IOVectorCache, error) {
	size := int64(len(buf))
	v := IOVector{
		FilePath: r.key, versionedPath: &r.cachePath, Policy: policy,
		Entries: []IOEntry{{Offset: off, Size: size, Data: buf}},
	}
	defer v.Release()
	mem, disk := r.fs.memCache, r.fs.diskCache
	entry := &v.Entries[0]
	if mem != nil && !mem.closed.Load() && !policy.Any(SkipMemoryCacheReads) {
		if err := mem.Read(r.ctx, &v); err != nil {
			return nil, err
		}
		if entry.CachedData != nil {
			copy(buf, entry.CachedData.Bytes())
			return mem, nil
		}
	}
	if err := disk.Read(r.ctx, &v); err != nil {
		return nil, err
	}
	if !entry.done {
		start := time.Now()
		metric.FSReadS3Counter.Inc()
		res, err := r.fs.server.Do(r.ctx, rangeRead{key: r.key, start: off, end: off + size, identity: &r.id, buf: buf})
		if err != nil {
			return nil, err
		}
		recordSourceRead(r.ctx, start, res.n)
		if res.n != size {
			return nil, io.ErrUnexpectedEOF
		}
		// Admission failures cannot invalidate a successful source read.
		_ = disk.Update(r.ctx, &v, true)
	}
	// Skip optional admission when the memory cache is already full.
	if mem != nil && !mem.closed.Load() && !policy.Any(SkipMemoryCacheWrites) &&
		int64(mem.BackingSize(len(buf))) <= mem.cache.Capacity()-mem.cache.Used() {
		entry.CachedData = mem.CopyToCacheData(r.ctx, buf)
		_ = mem.Update(r.ctx, &v, false)
	}
	return entry.fromCache, nil
}

// A single recent request is only an admission hint, never evidence of
// freshness. Sequential scans avoid a HEAD for each new offset. Repeated
// independent reads need a fresh identity check before any cache lookup.
type rangeProbe struct {
	key          string
	offset, size int64
}

func (s *S3FS) repeatedRange(key string, v *IOVector) bool {
	if len(v.Entries) != 1 || v.Policy.Any(SkipDiskCache) || v.Entries[0].done {
		return false
	}
	e := &v.Entries[0]
	if e.Size <= 0 || e.Size > rangeReadSmall || e.Offset < 0 || e.readAtMost {
		return false
	}
	if _, ok := s.rawStorage.(objectStorageIdentityReader); !ok {
		return false
	}
	probe := rangeProbe{key, e.Offset, e.Size}
	if prev := s.lastRange.Load(); prev != nil && *prev == probe {
		return true
	}
	s.lastRange.Store(&probe)
	return false
}

func (s *S3FS) readRepeatedRange(ctx context.Context, v *IOVector, path Path) (bool, error) {
	r, err := s.versionedReader(ctx, path)
	if err != nil {
		return true, err
	}
	if r == nil {
		return false, nil
	}
	e := &v.Entries[0]
	if e.Offset > r.id.Size-e.Size {
		return true, moerr.NewUnexpectedEOFNoCtx(path.File)
	}
	if int64(len(e.Data)) < e.Size {
		e.Data = make([]byte, e.Size)
	}
	e.fromCache, err = r.read(e.Data[:e.Size], e.Offset, v.Policy)
	e.done = err == nil && e.fromCache != nil
	return true, err
}
