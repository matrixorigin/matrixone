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

package backup

import (
	"context"
	"crypto/sha256"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

// Checkpoint writers issue a single immutable, contiguous ObjectBuffer per
// file. Hash those logical bytes before the destination applies its own
// encoding. Keep only completed writes, never the writer's data slices.
type rewriteChecksumFS struct {
	fileservice.FileService
	mu      sync.Mutex
	written map[string]rewriteChecksum
}

type rewriteChecksum struct {
	size int64
	sum  []byte
}

func checksumVector(vec fileservice.IOVector) rewriteChecksum {
	var offset int64
	h := sha256.New()
	for _, entry := range vec.Entries {
		if entry.Offset != offset || entry.ReaderForWrite != nil || entry.Size != int64(len(entry.Data)) {
			return rewriteChecksum{}
		}
		_, _ = h.Write(entry.Data)
		offset += entry.Size
	}
	return rewriteChecksum{size: offset, sum: h.Sum(nil)}
}

func (f *rewriteChecksumFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	digest := checksumVector(vec)
	if err := f.FileService.Write(ctx, vec); err != nil {
		return err
	}
	f.mu.Lock()
	if f.written == nil {
		f.written = make(map[string]rewriteChecksum)
	}
	f.written[vec.FilePath] = digest
	f.mu.Unlock()
	return nil
}

func (f *rewriteChecksumFS) checksum(ctx context.Context, name string, size int64) ([]byte, error) {
	f.mu.Lock()
	digest := f.written[name]
	f.mu.Unlock()
	if digest.sum == nil {
		// A different writer can use a stream, sparse entries or an existing
		// object. Never hash guessed bytes or silently omit the digest.
		return checksumFile(ctx, f.FileService, name)
	}
	if digest.size != size {
		return nil, moerr.NewInternalErrorf(ctx,
			"backup checkpoint %s size mismatch: wrote %d, stored %d", name, digest.size, size)
	}
	return digest.sum, nil
}
