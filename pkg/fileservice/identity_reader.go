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
	"io"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

// SupportsObjectIdentity distinguishes object stores from the disk and
// HDFS backends that can also be configured through S3FS.
func (s *S3FS) SupportsObjectIdentity() bool {
	_, ok := s.rawStorage.(objectStorageIdentityReader)
	return ok
}

// ListedObjectIdentity uses only a single strong ETag from LIST. Providers
// that omit it or use an ambiguous representation still need a HEAD.
func (s *S3FS) ListedObjectIdentity(entry *DirEntry) (ObjectIdentity, bool) {
	tag := entry.etag
	if len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"' || !singleStrongETag(tag, false) {
		return ObjectIdentity{}, false
	}
	if _, ok := s.rawStorage.(*MinioSDK); ok {
		// Like StatObject, the MinIO GET API expects the unquoted value.
		tag = tag[1 : len(tag)-1]
		if !singleStrongETag(tag, true) {
			return ObjectIdentity{}, false
		}
	}
	return ObjectIdentity{ETag: tag, Size: entry.Size}, true
}

// ReaderAtWithIdentity binds all ranges to the same generation, even without
// a disk cache. Path-only cache entries cannot satisfy this contract.
func (s *S3FS) ReaderAtWithIdentity(ctx context.Context, file string, id ObjectIdentity) (io.ReaderAt, error) {
	path, err := parseFilePathAtService(file, s.name)
	if err != nil {
		return nil, err
	}
	id, err = s.currentReadIdentity(id)
	if err != nil {
		return nil, err
	}
	return &identityReaderAt{ctx: ctx, fs: s, key: s.pathToKey(path.File), id: id}, nil
}

type identityReaderAt struct {
	ctx context.Context
	fs  *S3FS
	key string
	id  ObjectIdentity
}

func (r *identityReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, moerr.NewInvalidInput(r.ctx, "negative object offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.id.Size {
		return 0, io.EOF
	}
	size := min(int64(len(p)), r.id.Size-off)
	start := time.Now()
	metric.FSReadS3Counter.Inc()
	res, err := r.fs.server.Do(r.ctx, rangeRead{
		key: r.key, start: off, end: off + size, buf: p[:size], identity: &r.id,
	})
	elapsed := time.Since(start)
	statistic.StatsInfoFromContext(r.ctx).AddIOAccessTimeConsumption(elapsed)
	metric.FSReadDurationTotal.Observe(elapsed.Seconds())
	if err != nil {
		return 0, err
	}
	metric.FSReadDurationS3Read.Observe(elapsed.Seconds())
	perfcounter.Update(r.ctx, func(c *perfcounter.CounterSet) { c.FileService.S3ReadSize.Add(res.n) })
	if res.n != size {
		return int(res.n), io.ErrUnexpectedEOF
	}
	if size < int64(len(p)) {
		return int(size), io.EOF
	}
	return len(p), nil
}
