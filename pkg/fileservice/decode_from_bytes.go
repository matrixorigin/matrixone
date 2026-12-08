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
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// CachedDataDecoder optionally supplies cache admission and scoped sharing for
// conversion of bytes already read by the caller. It must not perform storage I/O.
type CachedDataDecoder interface {
	DecodeFromBytes(context.Context, *IOVector, []byte) error
}

// DecodeFromBytes converts exactly one immutable physical range. data must match
// that range in the write-once file; neither it nor a view may escape conversion.
// The caller owns the complete result IOVector and must Release it. Errors after
// admission release this call's results; rejected preexisting ownership is left
// untouched. FileServices without this capability use owned conversion.
func DecodeFromBytes(ctx context.Context, fs FileService, v *IOVector, data []byte) error {
	if err := validateByteDecode(ctx, v, data); err != nil {
		return err
	}
	if decoder, ok := fs.(CachedDataDecoder); ok {
		return decoder.DecodeFromBytes(ctx, v, data)
	}
	return decodeEntryBytes(ctx, v, data, DefaultCacheDataAllocator())
}

func validateByteDecode(ctx context.Context, v *IOVector, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if v == nil || len(v.Entries) != 1 || len(v.Caches) != 0 {
		return moerr.NewInvalidInputNoCtx("byte decode requires one entry and no custom caches")
	}
	e := &v.Entries[0]
	if e.Offset < 0 || e.Size <= 0 || e.Size != int64(len(data)) || e.ToCacheData.Decode == nil ||
		e.Data != nil || e.CachedData != nil || e.done || e.releaseData != nil || e.releaseCachedData != nil || e.decodeLease != nil ||
		e.WriterForRead != nil || e.ReadCloserForRead != nil || e.ReaderForWrite != nil {
		return moerr.NewInvalidInputNoCtx("invalid byte decode input or nonempty result entry")
	}
	if _, err := ParsePath(v.FilePath); err != nil {
		return err
	}
	return nil
}

func decodeEntryBytes(ctx context.Context, v *IOVector, data []byte, allocator CacheDataAllocator) error {
	e := &v.Entries[0]
	var result fscache.Data
	var err error
	runCallerCode(ctx, func() {
		result, err = e.ToCacheData.Decode(ctx, bytes.NewReader(data), data, e.allocatorForDecode(allocator))
	})
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		if result != nil {
			result.Release()
		}
		return err
	}
	if result == nil {
		return moerr.NewInvalidStateNoCtx("byte converter returned no data")
	}
	e.CachedData, e.done = result, true
	return nil
}

func (s *S3FS) DecodeFromBytes(ctx context.Context, v *IOVector, data []byte) (err error) {
	if err := validateByteDecode(ctx, v, data); err != nil {
		return err
	}
	path, err := parseFilePathAtService(v.FilePath, s.name)
	if err != nil {
		v.ReleaseReadResultOnError()
		return err
	}
	key := cleanObjectPath(path.File)
	// A decode leaves the count after every deferred step of the decode has run.
	count := s.ghosts.enter(key)
	defer count.leave()
	defer func() {
		if err != nil {
			v.ReleaseReadResultOnError()
		}
	}()
	// A decode begun while its object is being deleted reads no cache, decodes its bytes
	// outside the memory cache and caches nothing; one begun before holds the delete's
	// completion until it ends.
	deleting := s.ghosts.exist(key) || s.cacheRetired(path.File)
	v.resetCacheAdmission()
	if deleting {
		if s.memCache != nil {
			s.memCache.setDecodeAllocation(v, cacheAllocationTransient)
		}
	} else if err = s.ReadCache(ctx, v); err != nil || v.allDone() {
		return err
	}
	v.beginSourceRead(s.memCache)
	defer v.releaseSourceRead()
	var finish func()
	if !deleting {
		if finish, err = s.prepareSharedDecode(v); err != nil {
			return err
		}
	}
	if finish == nil && s.decodedReads != nil {
		if !s.decodedReads.beginRead() {
			return sharedDecodeClosed()
		}
		finish = s.decodedReads.endRead
	}
	if finish != nil {
		defer finish() // transfer lease before the error cleanup above
	}
	if err = decodeEntryBytes(ctx, v, data, s); err != nil {
		return err
	}
	if s.memCache != nil && !deleting && !s.ghosts.exist(key) && !s.cacheRetired(path.File) {
		err = s.memCache.Update(ctx, v, false)
	}
	return err
}

func (s *subPathFS) DecodeFromBytes(ctx context.Context, v *IOVector, data []byte) error {
	if err := validateByteDecode(ctx, v, data); err != nil {
		return err
	}
	p, err := s.toUpstreamFilePath(v.FilePath)
	if err != nil {
		return err
	}
	sub := *v
	sub.FilePath = p
	return DecodeFromBytes(ctx, s.upstream, &sub, data)
}

func (f *FileServices) DecodeFromBytes(ctx context.Context, v *IOVector, data []byte) error {
	if err := validateByteDecode(ctx, v, data); err != nil {
		return err
	}
	p, err := parseFilePathAtService(v.FilePath, "")
	if err != nil {
		return err
	}
	if p.Service == "" {
		p.Service = f.defaultName
	}
	fs, err := Get[FileService](f, p.Service)
	if err != nil {
		return err
	}
	return DecodeFromBytes(ctx, fs, v, data)
}
